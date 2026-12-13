package io.quarkiverse.messaging.outbox.hibernate.orm;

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
import org.eclipse.microprofile.config.ConfigProvider;
import org.hibernate.SessionFactory;
import org.hibernate.engine.jdbc.connections.spi.ConnectionProvider;
import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.jboss.logging.Logger;

import io.quarkiverse.messaging.outbox.runtime.OutboxConfig;
import io.quarkiverse.messaging.outbox.runtime.OutboxRuntimeConfig;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkiverse.messaging.outbox.spi.OutboxStoreContext;
import io.quarkiverse.messaging.outbox.store.sql.DatabaseKinds;
import io.quarkiverse.messaging.outbox.store.sql.KeyLock;
import io.quarkiverse.messaging.outbox.store.sql.KeyLockSetup;
import io.quarkiverse.messaging.outbox.store.sql.LockedWrite;
import io.quarkiverse.messaging.outbox.store.sql.OutboxDatabase;
import io.quarkus.hibernate.orm.PersistenceUnit;
import io.smallrye.common.annotation.Identifier;

@ApplicationScoped
@Default
@Identifier("hibernate-orm")
public class HibernateOrmOutboxStoreFactory implements OutboxStore.Factory {

    private static final Logger log = Logger.getLogger(HibernateOrmOutboxStoreFactory.class);

    /** The schema management strategies that create tables, and so the lock table too. */
    private static final Set<String> CREATING_STRATEGIES = Set.of("create", "drop-and-create", "update");

    @Inject
    @Any
    Instance<SessionFactory> sessionFactories;

    @Inject
    Instance<TransactionSynchronizationRegistry> txRegistryInstance;

    @Inject
    Instance<TransactionManager> transactionManagers;

    @Inject
    OutboxRuntimeConfig outboxConfig;

    @Inject
    @Any
    Instance<OutboxDatabase> databases;

    /** The {@code db-kind} of each persistence unit, read from its connection. */
    private final Map<String, String> dbKinds = new ConcurrentHashMap<>();

    /** The locks prepared on each persistence unit: the unit's name and the lock's description. */
    private final Set<String> preparedLocks = ConcurrentHashMap.newKeySet();

    @Override
    public OutboxStore create(OutboxStoreContext context) {
        String puName = Optional.ofNullable(context.getChannelConfig())
                .flatMap(cfg -> cfg.getOptionalValue("outbox.persistence-unit", String.class))
                .orElse(null);

        SessionFactory sf;
        if (puName != null && !PersistenceUnit.DEFAULT.equals(puName)) {
            Instance<SessionFactory> selected = sessionFactories
                    .select(new PersistenceUnit.PersistenceUnitLiteral(puName));
            if (selected.isUnsatisfied()) {
                throw new IllegalStateException(
                        "Persistence unit '" + puName + "' not found for outbox channel '" + context.getChannel() + "'");
            }
            sf = selected.get();
        } else {
            sf = sessionFactories.get();
        }

        // Optimistic mode sends first and writes only when needed: a transaction is optional.
        boolean optimistic = OutboxConfig.MODE_OPTIMISTIC.equals(OutboxConfig.mode(context.getChannelConfig()));
        boolean requireTx = Optional.ofNullable(context.getChannelConfig())
                .flatMap(cfg -> cfg.getOptionalValue("outbox.require-transaction", Boolean.class))
                .orElse(!optimistic);

        if (txRegistryInstance.isUnsatisfied()) {
            throw new IllegalStateException(
                    "TransactionSynchronizationRegistry not available. The Hibernate ORM outbox store requires JTA (quarkus-narayana-jta).");
        }
        TransactionManager transactionManager = transactionManagers.isResolvable() ? transactionManagers.get() : null;
        Config channelConfig = context.getChannelConfig();
        String unit = puName == null ? PersistenceUnit.DEFAULT : puName;
        String ordering = OutboxConfig.ordering(channelConfig);
        KeyLock keyLock = OutboxConfig.lockedWrite(channelConfig)
                ? LockedWrite.setUp(context.getChannel(), OutboxConfig.lockedWriteSetting(channelConfig).isPresent(),
                        ordering, () -> keyLock(context.getChannel(), channelConfig, sf, unit, transactionManager),
                        log::warn)
                : null;
        return new HibernateOrmOutboxStore(sf, txRegistryInstance.get(), transactionManager, context,
                Clock.systemUTC(), requireTx, OutboxConfig.removeAfterInsert(channelConfig), keyLock, ordering);
    }

    /**
     * Chooses the lock of a channel's locked writes and, once per persistence unit and lock, prepares it: the lock
     * table when the lock uses it, created when the unit's schema management creates tables, and the startup check.
     * The connections come from the unit's connection provider, outside any transaction of the caller.
     */
    private KeyLock keyLock(String channel, Config channelConfig, SessionFactory sf, String unit,
            TransactionManager transactionManager) {
        ConnectionProvider connections = sf.unwrap(SessionFactoryImplementor.class).getServiceRegistry()
                .requireService(ConnectionProvider.class);
        Transaction suspended = suspend(transactionManager);
        try {
            String dbKind = dbKinds.computeIfAbsent(unit, name -> dbKind(connections, name));
            KeyLock lock = KeyLock.choose(channel, OutboxConfig.lockedWriteLock(channelConfig), dbKind, databases,
                    outboxConfig.keyLockTableName());
            lock.warning().ifPresent(log::warn);
            log.infof("Channel '%s': locked writes with %s (%s, persistence unit %s)", channel, lock.description(),
                    DatabaseKinds.displayName(dbKind), unit);
            String key = unit + "|" + lock.description();
            if (preparedLocks.add(key)) {
                String strategyKey = PersistenceUnit.DEFAULT.equals(unit)
                        ? "quarkus.hibernate-orm.schema-management.strategy"
                        : "quarkus.hibernate-orm.\"" + unit + "\".schema-management.strategy";
                String strategy = ConfigProvider.getConfig().getOptionalValue(strategyKey, String.class)
                        .orElse("none");
                try {
                    KeyLockSetup.prepare(connections::getConnection, lock, channel,
                            "persistence unit '" + unit + "'", CREATING_STRATEGIES.contains(strategy),
                            "set " + strategyKey + " to update, create or drop-and-create in development",
                            outboxConfig.lockedWrite().verify());
                } catch (RuntimeException e) {
                    preparedLocks.remove(key);
                    throw e;
                }
            }
            return lock;
        } finally {
            resume(transactionManager, suspended);
        }
    }

    private static String dbKind(ConnectionProvider connections, String unit) {
        try (Connection connection = connections.getConnection()) {
            return DatabaseKinds.fromProductName(connection.getMetaData().getDatabaseProductName());
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read the database of persistence unit '" + unit + "': "
                    + e.getMessage(), e);
        }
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
