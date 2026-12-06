package io.quarkiverse.messaging.outbox.hibernate.reactive;

import java.time.Clock;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Default;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.hibernate.reactive.mutiny.Mutiny;
import org.jboss.logging.Logger;

import io.quarkiverse.messaging.outbox.runtime.OutboxConfig;
import io.quarkiverse.messaging.outbox.runtime.OutboxRuntimeConfig;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkiverse.messaging.outbox.spi.OutboxStoreContext;
import io.quarkiverse.messaging.outbox.store.sql.DatabaseKinds;
import io.quarkiverse.messaging.outbox.store.sql.KeyLock;
import io.quarkiverse.messaging.outbox.store.sql.LockedWrite;
import io.quarkiverse.messaging.outbox.store.sql.OutboxDatabase;
import io.smallrye.common.annotation.Identifier;
import io.vertx.core.Vertx;

@ApplicationScoped
@Default
@Identifier("hibernate-reactive")
public class HibernateReactiveOutboxStoreFactory implements OutboxStore.Factory {

    private static final Logger log = Logger.getLogger(HibernateReactiveOutboxStoreFactory.class);

    /** The schema management strategies that create tables, and so the lock table too. */
    private static final Set<String> CREATING_STRATEGIES = Set.of("create", "drop-and-create", "update");

    private static final String STRATEGY = "quarkus.hibernate-orm.schema-management.strategy";

    @Inject
    Mutiny.SessionFactory sessionFactory;

    @Inject
    Instance<Mutiny.Session> session;

    @Inject
    Vertx vertx;

    @Inject
    OutboxRuntimeConfig outboxConfig;

    @Inject
    @Any
    Instance<OutboxDatabase> databases;

    /** The locks prepared: their descriptions. The store uses the default persistence unit only. */
    private final Set<String> preparedLocks = ConcurrentHashMap.newKeySet();

    @Override
    public OutboxStore create(OutboxStoreContext context) {
        Duration signalDelay = Optional.ofNullable(context.getChannelConfig())
                .flatMap(cfg -> cfg.getOptionalValue("outbox.signal-delay", Duration.class))
                .orElse(Duration.ofMillis(100));
        // Same rule as the Hibernate ORM store: a transaction is required, except in optimistic mode, which sends
        // first and writes only when needed.
        boolean optimistic = OutboxConfig.MODE_OPTIMISTIC.equals(OutboxConfig.mode(context.getChannelConfig()));
        boolean requireTx = Optional.ofNullable(context.getChannelConfig())
                .flatMap(cfg -> cfg.getOptionalValue("outbox.require-transaction", Boolean.class))
                .orElse(!optimistic);
        Config channelConfig = context.getChannelConfig();
        String ordering = OutboxConfig.ordering(channelConfig);
        KeyLock keyLock = OutboxConfig.lockedWrite(channelConfig)
                ? LockedWrite.setUp(context.getChannel(), OutboxConfig.lockedWriteSetting(channelConfig).isPresent(),
                        ordering, () -> keyLock(context.getChannel(), channelConfig), log::warn)
                : null;
        // The CDI session resolves to the session of the current reactive @Transactional transaction.
        return new HibernateReactiveOutboxStore(sessionFactory, session.isResolvable() ? session::get : null,
                context, Clock.systemUTC(), signalDelay, vertx, requireTx,
                OutboxConfig.removeAfterInsert(channelConfig), keyLock, ordering);
    }

    /**
     * Chooses the lock of a channel's locked writes and, once per lock, prepares it: the lock table when the lock
     * uses it, created when the schema management creates tables, and the startup check. The database is the
     * default datasource's {@code db-kind}: the store has no JDBC connection to ask.
     */
    private KeyLock keyLock(String channel, Config channelConfig) {
        Config config = ConfigProvider.getConfig();
        String dbKind = config.getOptionalValue("quarkus.datasource.db-kind", String.class)
                .map(DatabaseKinds::fromDbKind)
                .orElseThrow(() -> new IllegalStateException("Channel '" + channel + "' has locked writes, but"
                        + " quarkus.datasource.db-kind is not set: the Hibernate Reactive store needs it to choose"
                        + " the lock"));
        KeyLock lock = KeyLock.choose(channel, OutboxConfig.lockedWriteLock(channelConfig), dbKind, databases,
                outboxConfig.keyLockTableName());
        lock.warning().ifPresent(log::warn);
        log.infof("Channel '%s': locked writes with %s (%s, default persistence unit)", channel, lock.description(),
                DatabaseKinds.displayName(dbKind));
        if (preparedLocks.add(lock.description())) {
            String strategy = config.getOptionalValue(STRATEGY, String.class).orElse("none");
            try {
                ReactiveKeyLockSetup.prepare(sessionFactory, vertx, lock, channel, "the default persistence unit",
                        CREATING_STRATEGIES.contains(strategy),
                        "set " + STRATEGY + " to update, create or drop-and-create in development",
                        outboxConfig.lockedWrite().verify());
            } catch (RuntimeException e) {
                preparedLocks.remove(lock.description());
                throw e;
            }
        }
        return lock;
    }
}
