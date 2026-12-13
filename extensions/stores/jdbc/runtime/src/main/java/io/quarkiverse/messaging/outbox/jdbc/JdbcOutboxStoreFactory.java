package io.quarkiverse.messaging.outbox.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Default;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.transaction.SystemException;
import jakarta.transaction.Transaction;
import jakarta.transaction.TransactionManager;
import jakarta.transaction.TransactionSynchronizationRegistry;

import org.eclipse.microprofile.config.Config;
import org.jboss.logging.Logger;

import io.agroal.api.AgroalDataSource;
import io.quarkiverse.messaging.outbox.runtime.OutboxConfig;
import io.quarkiverse.messaging.outbox.runtime.OutboxRuntimeConfig;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkiverse.messaging.outbox.spi.OutboxStoreContext;
import io.quarkiverse.messaging.outbox.store.sql.KeyLock;
import io.quarkiverse.messaging.outbox.store.sql.KeyLockSetup;
import io.quarkiverse.messaging.outbox.store.sql.LockedWrite;
import io.quarkiverse.messaging.outbox.store.sql.OutboxDatabase;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.smallrye.common.annotation.Identifier;

/**
 * Creates the {@link JdbcOutboxStore} of a channel, selected with {@code outbox.store=jdbc}. When no Hibernate store
 * is installed, {@link JdbcDefaultOutboxStoreFactory} also makes it the default store.
 * <p>
 * The first channel on a datasource detects the database and checks the outbox tables, creating them first with
 * {@code quarkus.messaging-outbox.jdbc.create-tables}.
 */
@ApplicationScoped
@Identifier(JdbcOutboxStoreFactory.ID)
public class JdbcOutboxStoreFactory implements OutboxStore.Factory {

    public static final String ID = "jdbc";

    private static final Logger log = Logger.getLogger(JdbcOutboxStoreFactory.class);

    @Inject
    @Any
    Instance<AgroalDataSource> dataSources;

    @Inject
    Instance<TransactionSynchronizationRegistry> txRegistries;

    @Inject
    Instance<TransactionManager> transactionManagers;

    @Inject
    JdbcOutboxTables tables;

    @Inject
    JdbcOutboxConfig config;

    @Inject
    OutboxRuntimeConfig outboxConfig;

    @Inject
    @Any
    Instance<OutboxDatabase> databases;

    /** The dialect of each datasource, once its tables have been checked. */
    private final Map<String, JdbcDialect> prepared = new ConcurrentHashMap<>();

    /** The locks prepared on each datasource: the datasource name and the lock's description. */
    private final Set<String> preparedLocks = ConcurrentHashMap.newKeySet();

    @Override
    public OutboxStore create(OutboxStoreContext context) {
        Config channelConfig = context.getChannelConfig();
        String dataSourceName = Optional.ofNullable(channelConfig)
                .flatMap(cfg -> cfg.getOptionalValue("outbox.datasource", String.class))
                .filter(name -> !DataSourceUtil.isDefault(name))
                .orElse(DataSourceUtil.DEFAULT_DATASOURCE_NAME);
        AgroalDataSource dataSource = dataSource(dataSourceName, context.getChannel());

        if (txRegistries.isUnsatisfied()) {
            throw new IllegalStateException("TransactionSynchronizationRegistry not available. The JDBC outbox store"
                    + " requires JTA (quarkus-narayana-jta).");
        }
        TransactionManager transactionManager = transactionManagers.isResolvable() ? transactionManagers.get() : null;

        JdbcDialect dialect = prepared.computeIfAbsent(dataSourceName,
                name -> prepare(dataSource, name, context.getChannel(), transactionManager));

        // Optimistic mode sends first and writes only when needed: a transaction is optional.
        boolean optimistic = OutboxConfig.MODE_OPTIMISTIC.equals(OutboxConfig.mode(channelConfig));
        boolean requireTransaction = Optional.ofNullable(channelConfig)
                .flatMap(cfg -> cfg.getOptionalValue("outbox.require-transaction", Boolean.class))
                .orElse(!optimistic);

        String ordering = OutboxConfig.ordering(channelConfig);
        KeyLock keyLock = OutboxConfig.lockedWrite(channelConfig)
                ? LockedWrite.setUp(context.getChannel(), OutboxConfig.lockedWriteSetting(channelConfig).isPresent(),
                        ordering, () -> keyLock(context.getChannel(), channelConfig, dialect, dataSource,
                                dataSourceName, transactionManager),
                        log::warn)
                : null;

        return new JdbcOutboxStore(dataSource, dialect, tables, txRegistries.get(), transactionManager, context,
                Clock.systemUTC(), requireTransaction, OutboxConfig.removeAfterInsert(channelConfig), keyLock,
                ordering);
    }

    /**
     * Chooses the lock of a channel's locked writes and, once per datasource and lock, prepares it: the lock table
     * when the lock uses it, and the startup check.
     */
    private KeyLock keyLock(String channel, Config channelConfig, JdbcDialect dialect, AgroalDataSource dataSource,
            String dataSourceName, TransactionManager transactionManager) {
        KeyLock lock = KeyLock.choose(channel, OutboxConfig.lockedWriteLock(channelConfig), dialect.dbKind(),
                databases, outboxConfig.keyLockTableName());
        lock.warning().ifPresent(log::warn);
        log.infof("Channel '%s': locked writes with %s (%s, datasource %s)", channel, lock.description(),
                dialect.productName(), dataSourceName);
        if (preparedLocks.add(dataSourceName + "|" + lock.description())) {
            Transaction suspended = suspend(transactionManager);
            try {
                KeyLockSetup.prepare(dataSource::getConnection, lock, channel, "datasource '" + dataSourceName + "'",
                        config.createTables(), "set quarkus.messaging-outbox.jdbc.create-tables=true in development",
                        outboxConfig.lockedWrite().verify());
            } catch (RuntimeException e) {
                preparedLocks.remove(dataSourceName + "|" + lock.description());
                throw e;
            } finally {
                resume(transactionManager, suspended);
            }
        }
        return lock;
    }

    private AgroalDataSource dataSource(String name, String channel) {
        Instance<AgroalDataSource> selected = DataSourceUtil.isDefault(name)
                ? dataSources.select(Default.Literal.INSTANCE)
                : dataSources.select(new io.quarkus.agroal.DataSource.DataSourceLiteral(name));
        if (!selected.isResolvable()) {
            throw new IllegalStateException("Channel '" + channel + "' uses the JDBC outbox store on datasource '"
                    + name + "', which is not configured" + (DataSourceUtil.isDefault(name)
                            ? ". Configure the default datasource, or set outbox.datasource"
                            : ""));
        }
        return selected.get();
    }

    /**
     * Detects the database and checks the tables, outside any transaction of the caller: a failed probe must not
     * spoil it.
     */
    private JdbcDialect prepare(AgroalDataSource dataSource, String dataSourceName, String channel,
            TransactionManager transactionManager) {
        Transaction suspended = suspend(transactionManager);
        try (Connection connection = dataSource.getConnection()) {
            String product = connection.getMetaData().getDatabaseProductName();
            JdbcDialect dialect = JdbcDialect.forProduct(product)
                    .orElseThrow(() -> unsupported(product, dataSourceName, channel));
            if (config.createTables() && !JdbcOutboxSchema.recordTableExists(connection, tables)) {
                log.infof("Creating the outbox tables %s and %s on datasource '%s'", tables.recordTable(),
                        tables.leaseTable(), dataSourceName);
                boolean autoCommit = connection.getAutoCommit();
                connection.setAutoCommit(false);
                try {
                    JdbcOutboxSchema.create(connection, dialect, tables);
                    connection.commit();
                } catch (SQLException e) {
                    connection.rollback();
                    throw e;
                } finally {
                    connection.setAutoCommit(autoCommit);
                }
            }
            try {
                JdbcOutboxSchema.check(connection, tables);
            } catch (SQLException e) {
                throw new IllegalStateException("The outbox tables " + tables.recordTable() + " and "
                        + tables.leaseTable() + " are missing or incomplete on datasource '" + dataSourceName
                        + "', used by channel '" + channel + "': " + e.getMessage() + ". Create them with the DDL"
                        + " in the documentation (Database schema), or set"
                        + " quarkus.messaging-outbox.jdbc.create-tables=true in development", e);
            }
            return dialect;
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot prepare the JDBC outbox store of channel '" + channel
                    + "' on datasource '" + dataSourceName + "': " + e.getMessage(), e);
        } finally {
            resume(transactionManager, suspended);
        }
    }

    static IllegalStateException unsupported(String product, String dataSourceName, String channel) {
        return new IllegalStateException("The JDBC outbox store supports PostgreSQL and MySQL. Datasource '"
                + dataSourceName + "' of channel '" + channel + "' is " + product
                + ". Use the Hibernate ORM store for other databases.");
    }

    private static Transaction suspend(TransactionManager transactionManager) {
        if (transactionManager == null) {
            return null;
        }
        try {
            return transactionManager.getTransaction() == null ? null : transactionManager.suspend();
        } catch (SystemException e) {
            throw new IllegalStateException("Cannot suspend the current transaction", e);
        }
    }

    private static void resume(TransactionManager transactionManager, Transaction suspended) {
        if (suspended == null) {
            return;
        }
        try {
            transactionManager.resume(suspended);
        } catch (Exception e) {
            throw new IllegalStateException("Cannot resume the suspended transaction", e);
        }
    }
}
