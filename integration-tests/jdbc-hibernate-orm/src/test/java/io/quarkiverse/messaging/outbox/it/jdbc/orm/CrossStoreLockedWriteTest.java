package io.quarkiverse.messaging.outbox.it.jdbc.orm;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.transaction.TransactionManager;
import jakarta.transaction.TransactionSynchronizationRegistry;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.agroal.api.AgroalDataSource;
import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkiverse.messaging.outbox.jdbc.JdbcDialect;
import io.quarkiverse.messaging.outbox.jdbc.JdbcOutboxStore;
import io.quarkiverse.messaging.outbox.jdbc.JdbcOutboxTables;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.spi.OutboxStoreContext;
import io.quarkiverse.messaging.outbox.spi.OutboxWrite;
import io.quarkiverse.messaging.outbox.store.sql.DatabaseKinds;
import io.quarkiverse.messaging.outbox.store.sql.KeyLock;
import io.quarkiverse.messaging.outbox.store.sql.OutboxDatabase;
import io.quarkus.narayana.jta.QuarkusTransaction;
import io.quarkus.test.QuarkusExtensionTest;

/**
 * Locked writes across stores: a channel written by the Hibernate ORM store and by the JDBC store takes the same lock
 * in both, so each waits for the other's transaction. Runs on PostgreSQL (advisory lock and lock table), and on MySQL
 * (lock table) through the second Surefire execution.
 */
public class CrossStoreLockedWriteTest {

    static final String AUTO = "shared";
    static final String TABLE = "shared-table";

    static final Duration BLOCKED = Duration.ofMillis(700);

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Writers.class))
            .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql")
            .overrideConfigKey(channel(AUTO, "connector"), "outbox-write-only")
            .overrideConfigKey(channel(AUTO, "outbox.relay.enabled"), "false")
            .overrideConfigKey(channel(AUTO, "outbox.ordering"), "key")
            .overrideConfigKey(channel(AUTO, "outbox.locked-write"), "true")
            .overrideConfigKey(channel(TABLE, "connector"), "outbox-write-only")
            .overrideConfigKey(channel(TABLE, "outbox.relay.enabled"), "false")
            .overrideConfigKey(channel(TABLE, "outbox.ordering"), "key")
            .overrideConfigKey(channel(TABLE, "outbox.locked-write"), "true")
            .overrideConfigKey(channel(TABLE, "outbox.locked-write.lock"), "table");

    static String channel(String name, String key) {
        return "mp.messaging.outgoing." + name + "." + key;
    }

    @Inject
    Writers writers;

    private ExecutorService executor;

    @BeforeEach
    void setUp() {
        executor = Executors.newFixedThreadPool(2);
        writers.clear();
    }

    @AfterEach
    void tearDown() {
        executor.shutdownNow();
    }

    @ParameterizedTest
    @ValueSource(strings = { AUTO, TABLE })
    void theJdbcStoreWaitsForTheHibernateStore(String channel) throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Void> first = hold(() -> writers.sendWithHibernate(channel, "k", "first"), release);
        CompletableFuture<Void> second = CompletableFuture.runAsync(
                () -> QuarkusTransaction.requiringNew().run(() -> writers.writeWithJdbc(channel, "k", "second")),
                executor);

        assertBlocked(second);
        release.countDown();
        first.get(10, TimeUnit.SECONDS);
        second.get(10, TimeUnit.SECONDS);
        assertThat(writers.payloads(channel)).containsExactly("first", "second");
    }

    @ParameterizedTest
    @ValueSource(strings = { AUTO, TABLE })
    void theHibernateStoreWaitsForTheJdbcStore(String channel) throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Void> first = hold(() -> writers.writeWithJdbc(channel, "k", "first"), release);
        CompletableFuture<Void> second = CompletableFuture.runAsync(
                () -> QuarkusTransaction.requiringNew().run(() -> writers.sendWithHibernate(channel, "k", "second")),
                executor);

        assertBlocked(second);
        release.countDown();
        first.get(10, TimeUnit.SECONDS);
        second.get(10, TimeUnit.SECONDS);
        assertThat(writers.payloads(channel)).containsExactly("first", "second");
    }

    /** Runs {@code write} in a transaction that stays open until {@code release}, once the write returned. */
    private CompletableFuture<Void> hold(Runnable write, CountDownLatch release) throws Exception {
        CountDownLatch written = new CountDownLatch(1);
        CompletableFuture<Void> held = CompletableFuture.runAsync(() -> QuarkusTransaction.requiringNew().run(() -> {
            write.run();
            written.countDown();
            try {
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }), executor);
        assertThat(written.await(10, TimeUnit.SECONDS)).as("the first write returned").isTrue();
        return held;
    }

    private static void assertBlocked(CompletableFuture<Void> write) {
        await().pollDelay(BLOCKED).atMost(BLOCKED.plusSeconds(1)).until(() -> true);
        assertThat(write).as("the second writer is blocked").isNotDone();
    }

    @ApplicationScoped
    public static class Writers {

        @Inject
        @Channel(AUTO)
        OutboxEmitter<String> auto;

        @Inject
        @Channel(TABLE)
        OutboxEmitter<String> table;

        @Inject
        SessionFactory sessionFactory;

        @Inject
        AgroalDataSource dataSource;

        @Inject
        JdbcOutboxTables tables;

        @Inject
        TransactionSynchronizationRegistry txRegistry;

        @Inject
        TransactionManager transactionManager;

        @Inject
        @Any
        Instance<OutboxDatabase> databases;

        /** Through the channel's emitter: the Hibernate ORM store, the default one. */
        public void sendWithHibernate(String channel, String key, String payload) {
            (AUTO.equals(channel) ? auto : table).sendAndAwait(key, payload);
        }

        /** Through a JDBC store built for the same channel, with the lock the channel's setting picks. */
        public void writeWithJdbc(String channel, String key, String payload) {
            OutboxRecord record = new OutboxRecord();
            record.setId(UUID.randomUUID());
            record.setChannel(channel);
            record.setMsgKey(key);
            record.setPayload(payload.getBytes());
            record.setPayloadType("java.lang.String");
            record.setStatus(OutboxRecord.STATUS_PENDING);
            jdbcStore(channel).write(OutboxWrite.of(record)).await().indefinitely();
        }

        private JdbcOutboxStore jdbcStore(String channel) {
            String product;
            try (Connection connection = dataSource.getConnection()) {
                product = connection.getMetaData().getDatabaseProductName();
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
            KeyLock lock = KeyLock.choose(channel, AUTO.equals(channel) ? "auto" : "table",
                    DatabaseKinds.fromProductName(product), databases, "outbox_key_lock");
            return new JdbcOutboxStore(dataSource, JdbcDialect.forProduct(product).orElseThrow(), tables, txRegistry,
                    transactionManager, new OutboxStoreContext(channel, null, "relay"), Clock.systemUTC(), true, false,
                    lock, "key");
        }

        /** The payloads of the channel, in {@code seq} order, without the quotes of JSON strings. */
        public List<String> payloads(String channel) {
            try (Connection connection = dataSource.getConnection();
                    var statement = connection
                            .prepareStatement("select payload from outbox_record where channel = ? order by seq")) {
                statement.setString(1, channel);
                List<String> payloads = new ArrayList<>();
                try (var rs = statement.executeQuery()) {
                    while (rs.next()) {
                        payloads.add(new String(rs.getBytes(1)).replace("\"", ""));
                    }
                }
                return payloads;
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        }

        public void clear() {
            try (Connection connection = dataSource.getConnection();
                    var statement = connection.prepareStatement("delete from outbox_record")) {
                statement.executeUpdate();
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        }
    }
}
