package io.quarkiverse.messaging.outbox.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.agroal.api.AgroalDataSource;
import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkiverse.messaging.outbox.store.sql.DatabaseKinds;
import io.quarkiverse.messaging.outbox.store.sql.KeyLock;
import io.quarkiverse.messaging.outbox.store.sql.KeyLockProbe;
import io.quarkiverse.messaging.outbox.store.sql.KeyLockSetup;
import io.quarkiverse.messaging.outbox.store.sql.LockKeys;
import io.quarkiverse.messaging.outbox.store.sql.LockStatement;
import io.quarkiverse.messaging.outbox.store.sql.NativeKeyLock;
import io.quarkiverse.messaging.outbox.store.sql.OutboxDatabase;
import io.quarkus.test.QuarkusExtensionTest;

/**
 * Locked writes on the Hibernate ORM store: a writer of a locked scope waits until the transaction holding it ends, so
 * per scope, {@code seq} order is commit order. The lock runs on the session's connection, through
 * {@code Session.doWork}. Runs on PostgreSQL, with the advisory lock and the lock table, and on MySQL, SQL Server and
 * Oracle through {@code integration-tests/hibernate-orm-<db>}. The schema strategy creates the lock table.
 */
public class HibernateOrmLockedWriteTest {

    static final String KEY = "locked-key";
    static final String STRICT = "locked-strict";
    static final String TABLE = "locked-table";
    static final String OWN = "locked-own";
    static final String UNLOCKED = "unlocked-key";

    /** Long enough for a write that isn't blocked to finish. */
    static final Duration BLOCKED = Duration.ofMillis(700);

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Writers.class, CollectorConnector.class,
                    SimpleStringMapper.class))
            .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql")
            .overrideConfigKey("quarkus.transaction-manager.default-transaction-timeout", "PT60S")
            .overrideConfigKey(channel(KEY, "connector"), "test-collector")
            .overrideConfigKey(channel(KEY, "outbox.relay.enabled"), "false")
            .overrideConfigKey(channel(KEY, "outbox.ordering"), "key")
            .overrideConfigKey(channel(KEY, "outbox.locked-write"), "true")
            .overrideConfigKey(channel(STRICT, "connector"), "test-collector")
            .overrideConfigKey(channel(STRICT, "outbox.relay.enabled"), "false")
            .overrideConfigKey(channel(STRICT, "outbox.locked-write"), "true")
            .overrideConfigKey(channel(TABLE, "connector"), "test-collector")
            .overrideConfigKey(channel(TABLE, "outbox.relay.enabled"), "false")
            .overrideConfigKey(channel(TABLE, "outbox.ordering"), "key")
            .overrideConfigKey(channel(TABLE, "outbox.locked-write"), "true")
            .overrideConfigKey(channel(TABLE, "outbox.locked-write.lock"), "table")
            .overrideConfigKey(channel(OWN, "connector"), "test-collector")
            .overrideConfigKey(channel(OWN, "outbox.relay.enabled"), "false")
            .overrideConfigKey(channel(OWN, "outbox.ordering"), "key")
            .overrideConfigKey(channel(OWN, "outbox.locked-write"), "true")
            .overrideConfigKey(channel(OWN, "outbox.require-transaction"), "false")
            .overrideConfigKey(channel(UNLOCKED, "connector"), "test-collector")
            .overrideConfigKey(channel(UNLOCKED, "outbox.relay.enabled"), "false")
            .overrideConfigKey(channel(UNLOCKED, "outbox.ordering"), "key");

    static String channel(String channel, String key) {
        return "mp.messaging.outgoing." + channel + "." + key;
    }

    @Inject
    Writers writers;

    private ExecutorService executor;

    @BeforeEach
    void setUp() {
        writers.deleteAll();
        executor = Executors.newCachedThreadPool();
    }

    @AfterEach
    void tearDown() {
        executor.shutdownNow();
    }

    @Test
    void aWriterOfTheSameKeyWaitsForTheCommit() throws Exception {
        Hold first = hold(KEY, "k", "first");
        Future<?> second = executor.submit(() -> writers.send(KEY, "k", "second"));

        assertBlocked(second);
        first.release();
        second.get(10, TimeUnit.SECONDS);

        assertThat(writers.payloadsInSeqOrder(KEY)).containsExactly("first", "second");
    }

    @Test
    void otherKeysDoNotWait() throws Exception {
        Hold first = hold(KEY, "k", "first");
        executor.submit(() -> writers.send(KEY, "j", "other")).get(10, TimeUnit.SECONDS);
        first.release();
    }

    @Test
    void recordsWithoutKeyAreNotLocked() throws Exception {
        Hold first = hold(KEY, null, "first");
        executor.submit(() -> writers.send(KEY, null, "second")).get(10, TimeUnit.SECONDS);
        first.release();
    }

    @Test
    void aStrictChannelLocksEveryKey() throws Exception {
        Hold first = hold(STRICT, "k", "first");
        Future<?> second = executor.submit(() -> writers.send(STRICT, "j", "second"));

        assertBlocked(second);
        first.release();
        second.get(10, TimeUnit.SECONDS);

        assertThat(writers.payloadsInSeqOrder(STRICT)).containsExactly("first", "second");
    }

    @Test
    void theLockTableExcludesToo() throws Exception {
        Hold first = hold(TABLE, "k", "first");
        Future<?> second = executor.submit(() -> writers.send(TABLE, "k", "second"));
        Future<?> other = executor.submit(() -> writers.send(TABLE, "j", "other"));

        other.get(10, TimeUnit.SECONDS);
        assertBlocked(second);
        first.release();
        second.get(10, TimeUnit.SECONDS);

        assertThat(writers.payloadsInSeqOrder(TABLE)).containsExactly("first", "other", "second");
        assertThat(writers.lockTableRows()).isEqualTo(LockKeys.SLOTS);
    }

    @Test
    void aRollbackReleasesTheLock() throws Exception {
        Hold first = hold(KEY, "k", "rolled-back");
        Future<?> second = executor.submit(() -> writers.send(KEY, "k", "second"));

        assertBlocked(second);
        first.rollBack();
        second.get(10, TimeUnit.SECONDS);

        assertThat(writers.payloadsInSeqOrder(KEY)).containsExactly("second");
    }

    @Test
    void aWriteInItsOwnTransactionWaitsToo() throws Exception {
        Hold first = hold(OWN, "k", "first");
        Future<?> second = executor.submit(() -> writers.sendWithoutTransaction(OWN, "k", "second"));

        assertBlocked(second);
        first.release();
        second.get(10, TimeUnit.SECONDS);

        assertThat(writers.payloadsInSeqOrder(OWN)).containsExactly("first", "second");
    }

    @Test
    void withoutLockedWritesTheLaterInsertCommitsFirst() throws Exception {
        // The hole that locked writes close: the second insert draws a higher seq, and commits first.
        Hold first = hold(UNLOCKED, "k", "first");
        executor.submit(() -> writers.send(UNLOCKED, "k", "second")).get(10, TimeUnit.SECONDS);

        assertThat(writers.payloadsInSeqOrder(UNLOCKED)).containsExactly("second");
        first.release();
        assertThat(writers.payloadsInSeqOrder(UNLOCKED)).containsExactly("first", "second");
    }

    @Test
    void oppositeKeyOrdersDeadlockAndOneTransactionFails() throws Exception {
        CountDownLatch firstLocked = new CountDownLatch(2);
        Future<?> ab = executor.submit(() -> writers.sendTwo(KEY, "a", "b", firstLocked));
        Future<?> ba = executor.submit(() -> writers.sendTwo(KEY, "b", "a", firstLocked));

        List<Throwable> failures = new ArrayList<>();
        for (Future<?> writer : List.of(ab, ba)) {
            try {
                writer.get(30, TimeUnit.SECONDS);
            } catch (java.util.concurrent.ExecutionException e) {
                failures.add(e.getCause());
            }
        }
        assertThat(failures).hasSize(1);
        assertThat(writers.payloadsInSeqOrder(KEY)).hasSize(2);
    }

    @Test
    void theDatabaseLockIsUsed() throws Exception {
        Hold first = hold(KEY, "k", "first");
        String dbKind = writers.dbKind();
        KeyLock lock = KeyLock.choose(KEY, "auto", dbKind, writers.databases(), "outbox_key_lock");
        if (dbKind.equals(DatabaseKinds.POSTGRESQL)) {
            // The advisory lock in its two-int form: objsubid 2.
            assertThat(writers.count("select count(*) from pg_locks where locktype = 'advisory' and objsubid = 2"))
                    .isEqualTo(1);
        } else if (!lock.isNative()) {
            assertThat(writers.lockTableRows()).isEqualTo(LockKeys.SLOTS);
        }
        // Whatever the lock, another connection can't take it on the held key, and can on another key.
        assertThat(lock.isNative()).isEqualTo(DatabaseKinds.hasNativeLock(dbKind));
        assertThat(writers.canTake(lock, LockKeys.hash(KEY, "k"))).isFalse();
        assertThat(writers.canTake(lock, LockKeys.hash(KEY, "other"))).isTrue();
        first.release();
    }

    @Test
    void theStartupCheckRefusesALockThatDoesNotExclude() {
        String one = writers.dbKind().equals(DatabaseKinds.ORACLE) ? "select 1 from dual" : "select 1";
        NativeKeyLock fake = new NativeKeyLock() {
            @Override
            public LockStatement lock(long hash) {
                return new LockStatement(one);
            }

            @Override
            public LockStatement tryLock(long hash) {
                return new LockStatement(one);
            }

            @Override
            public String description() {
                return "a lock that locks nothing";
            }
        };
        String dbKind = writers.dbKind();
        OutboxDatabase database = new OutboxDatabase() {
            @Override
            public Set<String> dbKinds() {
                return Set.of(dbKind);
            }

            @Override
            public Optional<NativeKeyLock> nativeLock() {
                return Optional.of(fake);
            }
        };
        KeyLock lock = KeyLock.choose("c", "native", dbKind, List.of(database), "outbox_key_lock");

        assertThatThrownBy(() -> KeyLockSetup.prepare(writers::connection, lock, "c",
                "datasource '<default>'", false, "", true))
                .hasMessageContaining("a lock that locks nothing, does not exclude on datasource '<default>'");

        KeyLock real = KeyLock.choose("c", "auto", dbKind, writers.databases(), "outbox_key_lock");
        KeyLockSetup.prepare(writers::connection, real, "c", "datasource '<default>'", false, "",
                true);
    }

    private Hold hold(String channel, String key, String payload) throws Exception {
        CountDownLatch sent = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Hold hold = new Hold(release);
        hold.future = executor.submit(() -> writers.sendAndHold(channel, key, payload, sent, release, hold));
        assertThat(sent.await(10, TimeUnit.SECONDS)).isTrue();
        return hold;
    }

    private static void assertBlocked(Future<?> writer) {
        await().pollDelay(BLOCKED).atMost(BLOCKED.plusSeconds(1)).until(() -> true);
        assertThat(writer.isDone()).as("the second writer is blocked").isFalse();
    }

    static final class Hold {
        final CountDownLatch release;
        volatile boolean rollBack;
        Future<?> future;

        Hold(CountDownLatch release) {
            this.release = release;
        }

        void release() throws Exception {
            release.countDown();
            future.get(10, TimeUnit.SECONDS);
        }

        void rollBack() throws Exception {
            rollBack = true;
            release.countDown();
            try {
                future.get(10, TimeUnit.SECONDS);
            } catch (java.util.concurrent.ExecutionException expected) {
                // the forced rollback
            }
        }
    }

    @ApplicationScoped
    public static class Writers {

        @Inject
        AgroalDataSource dataSource;

        @Inject
        jakarta.enterprise.inject.Instance<OutboxDatabase> databases;

        @Inject
        @Channel(KEY)
        OutboxEmitter<String> key;

        @Inject
        @Channel(STRICT)
        OutboxEmitter<String> strict;

        @Inject
        @Channel(TABLE)
        OutboxEmitter<String> table;

        @Inject
        @Channel(OWN)
        OutboxEmitter<String> own;

        @Inject
        @Channel(UNLOCKED)
        OutboxEmitter<String> unlocked;

        public Connection connection() throws SQLException {
            return dataSource.getConnection();
        }

        public List<OutboxDatabase> databases() {
            return databases.stream().toList();
        }

        OutboxEmitter<String> emitter(String channel) {
            return switch (channel) {
                case KEY -> key;
                case STRICT -> strict;
                case TABLE -> table;
                case OWN -> own;
                case UNLOCKED -> unlocked;
                default -> throw new IllegalArgumentException(channel);
            };
        }

        @Transactional
        public void send(String channel, String key, String payload) {
            emit(channel, key, payload);
        }

        public void sendWithoutTransaction(String channel, String key, String payload) {
            emit(channel, key, payload);
        }

        @Transactional
        public void sendAndHold(String channel, String key, String payload, CountDownLatch sent,
                CountDownLatch release, Hold hold) {
            emit(channel, key, payload);
            sent.countDown();
            try {
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (hold.rollBack) {
                throw new IllegalStateException("roll back");
            }
        }

        /** Sends on {@code first}, waits until the other writer has too, then sends on {@code second}. */
        @Transactional
        public void sendTwo(String channel, String first, String second, CountDownLatch bothLocked) {
            emit(channel, first, first);
            bothLocked.countDown();
            try {
                bothLocked.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            emit(channel, second, second);
        }

        private void emit(String channel, String key, String payload) {
            if (key == null) {
                emitter(channel).sendAndAwait(payload);
            } else {
                emitter(channel).sendAndAwait(key, payload);
            }
        }

        /** The committed payloads of a channel. On SQL Server, without waiting for uncommitted rows, as the relay. */
        public List<String> payloadsInSeqOrder(String channel) {
            String hint = dbKind().equals(DatabaseKinds.MSSQL) ? " with (readpast)" : "";
            List<String> payloads = new ArrayList<>();
            try (Connection connection = dataSource.getConnection();
                    PreparedStatement statement = connection.prepareStatement(
                            "select payload from outbox_record" + hint + " where channel = ? order by seq")) {
                statement.setString(1, channel);
                try (ResultSet rs = statement.executeQuery()) {
                    while (rs.next()) {
                        payloads.add(new String(rs.getBytes(1)));
                    }
                }
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
            return payloads;
        }

        /** Whether a connection of its own can take the lock on a key now, without waiting. Rolls back. */
        public boolean canTake(KeyLock lock, long hash) {
            LockStatement tryLock = lock.tryLock(hash);
            try (Connection connection = dataSource.getConnection()) {
                connection.setAutoCommit(false);
                try (PreparedStatement statement = connection.prepareStatement(tryLock.sql())) {
                    for (int i = 0; i < tryLock.parameters().size(); i++) {
                        statement.setObject(i + 1, tryLock.parameters().get(i));
                    }
                    if (tryLock.call()) {
                        statement.execute();
                        return true;
                    }
                    try (ResultSet rs = statement.executeQuery()) {
                        return KeyLockProbe.granted(rs.next() ? rs.getObject(1) : null);
                    }
                } catch (SQLException refused) {
                    return false;
                } finally {
                    connection.rollback();
                }
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        }

        public long lockTableRows() {
            return count("select count(*) from outbox_key_lock");
        }

        public long count(String sql) {
            try (Connection connection = dataSource.getConnection();
                    PreparedStatement statement = connection.prepareStatement(sql);
                    ResultSet rs = statement.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        }

        public String dbKind() {
            try (Connection connection = dataSource.getConnection()) {
                return DatabaseKinds.fromProductName(connection.getMetaData().getDatabaseProductName());
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        }

        public void deleteAll() {
            try (Connection connection = dataSource.getConnection()) {
                connection.createStatement().executeUpdate("delete from outbox_record");
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        }
    }
}
