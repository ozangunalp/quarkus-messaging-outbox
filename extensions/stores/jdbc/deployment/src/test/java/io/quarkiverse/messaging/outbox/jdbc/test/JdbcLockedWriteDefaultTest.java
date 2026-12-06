package io.quarkiverse.messaging.outbox.jdbc.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkus.test.QuarkusExtensionTest;

/**
 * Locked writes are on by default for {@code ordering=key} channels whose relay polls the table. Where the default
 * can't set the lock up, here a lock table that is missing and that nothing creates, the channel runs unlocked with a
 * warning instead of failing startup. The outbox tables come from the documented script, without the lock table.
 */
public class JdbcLockedWriteDefaultTest {

    static final String NATIVE = "default-native";
    static final String MISSING_TABLE = "default-missing-table";
    static final String STRICT = "explicit-strict";

    static final Duration BLOCKED = Duration.ofMillis(700);

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Writers.class, CollectorConnector.class,
                    SimpleStringMapper.class))
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql")
            .overrideConfigKey("quarkus.datasource.devservices.init-script-path",
                    "META-INF/quarkus-messaging-outbox/jdbc/postgresql.sql")
            .overrideConfigKey("quarkus.messaging-outbox.key-lock-table-name", "missing_key_lock")
            .overrideConfigKey("quarkus.transaction-manager.default-transaction-timeout", "PT60S")
            .overrideConfigKey(channel(NATIVE, "connector"), "test-collector")
            .overrideConfigKey(channel(NATIVE, "outbox.ordering"), "key")
            .overrideConfigKey(channel(MISSING_TABLE, "connector"), "test-collector")
            .overrideConfigKey(channel(MISSING_TABLE, "outbox.ordering"), "key")
            .overrideConfigKey(channel(MISSING_TABLE, "outbox.locked-write.lock"), "table")
            .overrideConfigKey(channel(STRICT, "connector"), "test-collector")
            .overrideConfigKey(channel(STRICT, "outbox.locked-write"), "true")
            .setLogRecordPredicate(record -> record.getLevel().intValue() >= Level.WARNING.intValue()
                    && record.getMessage() != null && record.getMessage().startsWith("Channel '"))
            .assertLogRecords(records -> {
                assertThat(records).anySatisfy(record -> assertThat(record.getMessage()).contains(
                        "Channel '" + MISSING_TABLE + "' runs without locked writes, which are on by default",
                        "missing_key_lock", "outbox.locked-write=false"));
                assertThat(records).anySatisfy(record -> assertThat(record.getMessage()).contains(
                        "Channel '" + STRICT + "' has locked writes with outbox.ordering=strict"));
                assertThat(records).noneSatisfy(record -> assertThat(record.getMessage()).contains(NATIVE));
            });

    static String channel(String channel, String key) {
        return "mp.messaging.outgoing." + channel + "." + key;
    }

    @Inject
    Writers writers;

    private ExecutorService executor;

    @BeforeEach
    void setUp() {
        executor = Executors.newCachedThreadPool();
    }

    @AfterEach
    void tearDown() {
        executor.shutdownNow();
    }

    @Test
    void aKeyChannelLocksByDefault() throws Exception {
        assertThat(waits(NATIVE)).isTrue();
    }

    @Test
    void theDefaultRunsUnlockedWhenItCannotSetTheLockUp() throws Exception {
        assertThat(waits(MISSING_TABLE)).isFalse();
    }

    /** Whether a second writer of a key waits while a first one holds its transaction open. */
    private boolean waits(String channel) throws Exception {
        CountDownLatch sent = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Future<?> first = executor.submit(() -> writers.sendAndHold(channel, "k", "first", sent, release));
        assertThat(sent.await(10, TimeUnit.SECONDS)).isTrue();
        Future<?> second = executor.submit(() -> writers.send(channel, "k", "second"));

        await().pollDelay(BLOCKED).atMost(BLOCKED.plusSeconds(1)).until(() -> true);
        boolean waited = !second.isDone();
        release.countDown();
        first.get(10, TimeUnit.SECONDS);
        second.get(10, TimeUnit.SECONDS);
        return waited;
    }

    @ApplicationScoped
    public static class Writers {

        @Inject
        @Channel(NATIVE)
        OutboxEmitter<String> nativeLock;

        @Inject
        @Channel(MISSING_TABLE)
        OutboxEmitter<String> missingTable;

        @Inject
        @Channel(STRICT)
        OutboxEmitter<String> strict;

        OutboxEmitter<String> emitter(String channel) {
            return switch (channel) {
                case NATIVE -> nativeLock;
                case MISSING_TABLE -> missingTable;
                default -> strict;
            };
        }

        @Transactional
        public void send(String channel, String key, String payload) {
            emitter(channel).sendAndAwait(key, payload);
        }

        @Transactional
        public void sendAndHold(String channel, String key, String payload, CountDownLatch sent,
                CountDownLatch release) {
            emitter(channel).sendAndAwait(key, payload);
            sent.countDown();
            try {
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
