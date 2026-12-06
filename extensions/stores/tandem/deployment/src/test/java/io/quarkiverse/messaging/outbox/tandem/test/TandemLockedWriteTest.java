package io.quarkiverse.messaging.outbox.tandem.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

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
 * {@code outbox.locked-write}, on by default for Tandem: with it, a transaction writing a key waits for another
 * transaction writing the same key to end, so the rows commit in the order they were written. Without it, it doesn't
 * wait.
 */
public class TandemLockedWriteTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = TandemRows.extensionTest(Sender.class)
            .overrideConfigKey("mp.messaging.outgoing.locked.connector", "outbox-write-only")
            .overrideConfigKey("mp.messaging.outgoing.locked.outbox.store", "tandem")
            .overrideConfigKey("mp.messaging.outgoing.unlocked.connector", "outbox-write-only")
            .overrideConfigKey("mp.messaging.outgoing.unlocked.outbox.store", "tandem")
            .overrideConfigKey("mp.messaging.outgoing.unlocked.outbox.locked-write", "false");

    @Inject
    Sender sender;

    @Inject
    TandemRows rows;

    private ExecutorService executor;

    @BeforeEach
    void clear() {
        rows.clear();
        executor = Executors.newFixedThreadPool(2);
    }

    @AfterEach
    void stop() {
        executor.shutdownNow();
    }

    @Test
    void aSecondWriterToTheSameKeyWaitsForTheFirstToCommit() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Void> first = holdOpen("locked", "agg-1", release);

        CompletableFuture<Void> second = CompletableFuture.runAsync(() -> sender.send("locked", "agg-1", 2), executor);
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).until(() -> !second.isDone());

        release.countDown();
        first.get(10, TimeUnit.SECONDS);
        second.get(10, TimeUnit.SECONDS);
        assertThat(rows.all()).extracting(row -> row.payload().get("n").asInt()).containsExactly(1, 2);
    }

    @Test
    void withoutTheLock_aSecondWriterDoesNotWait() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Void> first = holdOpen("unlocked", "agg-2", release);

        CompletableFuture.runAsync(() -> sender.send("unlocked", "agg-2", 2), executor).get(10, TimeUnit.SECONDS);

        release.countDown();
        first.get(10, TimeUnit.SECONDS);
        assertThat(rows.all()).hasSize(2);
    }

    /** Sends in a transaction that stays open until {@code release}, once the send returned. */
    private CompletableFuture<Void> holdOpen(String channel, String key, CountDownLatch release) throws Exception {
        CountDownLatch sent = new CountDownLatch(1);
        CompletableFuture<Void> first = CompletableFuture
                .runAsync(() -> sender.sendAndHold(channel, key, 1, sent, release), executor);
        assertThat(sent.await(10, TimeUnit.SECONDS)).isTrue();
        return first;
    }

    @ApplicationScoped
    public static class Sender {

        @Inject
        @Channel("locked")
        OutboxEmitter<Map<String, Integer>> locked;

        @Inject
        @Channel("unlocked")
        OutboxEmitter<Map<String, Integer>> unlocked;

        @Transactional
        void send(String channel, String key, int n) {
            emitter(channel).sendAndAwait(key, Map.of("n", n));
        }

        @Transactional
        void sendAndHold(String channel, String key, int n, CountDownLatch sent, CountDownLatch release) {
            emitter(channel).sendAndAwait(key, Map.of("n", n));
            sent.countDown();
            try {
                release.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }

        private OutboxEmitter<Map<String, Integer>> emitter(String channel) {
            return channel.equals("locked") ? locked : unlocked;
        }
    }
}
