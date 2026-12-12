package io.quarkiverse.messaging.outbox.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.eclipse.microprofile.reactive.messaging.Message;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.quarkiverse.messaging.outbox.OutboxMetadata;
import io.quarkiverse.messaging.outbox.runtime.OutboxConfig;
import io.quarkiverse.messaging.outbox.runtime.OutboxEmitterImpl;
import io.quarkiverse.messaging.outbox.spi.ClaimRequest;
import io.quarkiverse.messaging.outbox.spi.HoldingWriter;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordMapper;
import io.quarkiverse.messaging.outbox.spi.OutboxStats;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkiverse.messaging.outbox.spi.OutboxWrite;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;

/**
 * The decisions of optimistic mode, with a store that plays the transaction: {@link TxStore#commit()} runs the
 * commit hooks as a JTA commit would. The direct sends are captured, and the test acks or nacks them.
 */
class OptimisticEmitterTest {

    private static final Duration SHORT_WAIT = Duration.ofMillis(50);

    private final List<Message<?>> sent = new CopyOnWriteArrayList<>();
    private final List<OutboxRecord> rolledBack = new CopyOnWriteArrayList<>();
    private TxStore store;
    private OutboxEmitterImpl<String> emitter;

    @AfterEach
    void close() {
        if (emitter != null) {
            emitter.close();
        }
    }

    private OutboxEmitterImpl<String> emitter(boolean jta, Duration ackWait, Duration maxHold, boolean subscribe) {
        return emitter(jta, ackWait, maxHold, subscribe, Duration.ofSeconds(30));
    }

    /** @param hold how long a record is held, renewed every third of it: {@code outbox.lease-duration} */
    private OutboxEmitterImpl<String> emitter(boolean jta, Duration ackWait, Duration maxHold, boolean subscribe,
            Duration hold) {
        store = new TxStore(jta);
        OutboxConfig config = new OutboxConfig(null, null, 100, -1, Duration.ofSeconds(1), Duration.ofMinutes(1),
                Duration.ofSeconds(5), hold, "none", "delete", 1024, false,
                Duration.ofDays(7), Duration.ofHours(1), "optimistic", ackWait, maxHold, null);
        emitter = new OutboxEmitterImpl<>("orders", store, new StringMapper(), null, List.of(), null, config,
                (record, message) -> rolledBack.add(record));
        if (subscribe) {
            Multi.createFrom().publisher(emitter.getPublisher()).subscribe().with(sent::add);
        }
        return emitter;
    }

    private OutboxEmitterImpl<String> jtaEmitter() {
        return emitter(true, SHORT_WAIT, Duration.ofMinutes(3), true);
    }

    private static UUID idOf(Message<?> message) {
        return message.getMetadata(OutboxMetadata.class).flatMap(OutboxMetadata::getId).orElseThrow();
    }

    // --- In a JTA transaction: the decision is taken at the commit ---

    @Test
    void ackBeforeTheCommitWritesNothing() {
        jtaEmitter().sendAndAwait("a");
        assertThat(sent).hasSize(1);

        sent.get(0).ack();
        store.commit();

        assertThat(store.records).isEmpty();
    }

    @Test
    void nackBeforeTheCommitWritesTheRecordForTheRelay() {
        jtaEmitter().sendAndAwait("a");
        sent.get(0).nack(new RuntimeException("broker down"));
        store.commit();

        assertThat(store.records).hasSize(1);
        OutboxRecord record = store.records.values().iterator().next();
        assertThat(record.getClaimedBy()).isNull();
        assertThat(record.getId()).isEqualTo(idOf(sent.get(0)));
    }

    @Test
    void ackWhileTheCommitWaitsWritesNothing() {
        emitter(true, Duration.ofSeconds(5), Duration.ofMinutes(3), true).sendAndAwait("a");
        Message<?> message = sent.get(0);
        Thread acker = new Thread(() -> {
            await().pollDelay(Duration.ofMillis(100)).until(() -> true);
            message.ack();
        });
        acker.start();

        long start = System.nanoTime();
        store.commit();

        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        assertThat(store.records).isEmpty();
    }

    @Test
    void noOutcomeAtTheCommitWritesTheRecordHeld_andAnAckDeletesIt() {
        jtaEmitter().sendAndAwait("a");
        store.commit();

        OutboxRecord record = store.only();
        assertThat(record.getClaimedBy()).startsWith(HoldingWriter.HOLDER_PREFIX);
        assertThat(record.getClaimedUntil()).isAfter(Instant.now());

        sent.get(0).ack();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(store.records).isEmpty());
    }

    @Test
    void noOutcomeAtTheCommit_thenANackReleasesTheRecordToTheRelay() {
        jtaEmitter().sendAndAwait("a");
        store.commit();
        assertThat(store.only().getClaimedBy()).startsWith(HoldingWriter.HOLDER_PREFIX);

        sent.get(0).nack(new RuntimeException("late failure"));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(store.only().getClaimedBy()).isNull());
    }

    @Test
    void anOutcomeBetweenTheDecisionAndTheEndOfTheCommitIsNotLost() {
        jtaEmitter().sendAndAwait("a");
        // The record is written held, and the ack arrives before afterCompletion runs.
        store.commit(() -> sent.get(0).ack());

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(store.records).isEmpty());
    }

    @Test
    void noOutcomeWithinMaxHoldReleasesTheRecordToTheRelay() {
        emitter(true, SHORT_WAIT, Duration.ofMillis(300), true).sendAndAwait("a");
        store.commit();
        assertThat(store.only().getClaimedBy()).startsWith(HoldingWriter.HOLDER_PREFIX);

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(store.only().getClaimedBy()).isNull());
        // A late ack no longer touches the record: the relay owns it.
        sent.get(0).ack();
        await().during(Duration.ofMillis(300)).atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(store.records).hasSize(1));
    }

    @Test
    void rollbackAfterAnAckCallsTheRollbackHandler() {
        jtaEmitter().sendAndAwait("a");
        sent.get(0).ack();
        store.rollback();

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(rolledBack).hasSize(1));
        assertThat(rolledBack.get(0).getId()).isEqualTo(idOf(sent.get(0)));
        assertThat(store.records).isEmpty();
    }

    @Test
    void rollbackWhilePendingCallsTheRollbackHandlerOnALateAck() {
        jtaEmitter().sendAndAwait("a");
        store.rollback();
        assertThat(rolledBack).isEmpty();

        sent.get(0).ack();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(rolledBack).hasSize(1));
    }

    @Test
    void rollbackAfterANackDoesNotCallTheRollbackHandler() {
        jtaEmitter().sendAndAwait("a");
        store.rollback();
        sent.get(0).nack(new RuntimeException("broker down"));

        await().during(Duration.ofMillis(300)).atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(rolledBack).isEmpty());
        assertThat(store.records).isEmpty();
    }

    @Test
    void aTransactionThatCannotTakeTheRecordSendsNothing() {
        jtaEmitter();
        store.inactive.set(true);

        assertThatThrownBy(() -> emitter.sendAndAwait("a")).isInstanceOf(IllegalStateException.class);
        assertThat(sent).isEmpty();
    }

    // --- Without a commit hook (Hibernate Reactive, or no transaction): send() waits up to ack-wait ---

    @Test
    void withoutAHook_anAckWithinTheWaitWritesNothing() {
        emitter(false, Duration.ofSeconds(5), Duration.ofMinutes(3), true);
        AtomicBoolean done = new AtomicBoolean();
        emitter.send("a").subscribe().with(v -> done.set(true));

        await().atMost(Duration.ofSeconds(2)).until(() -> sent.size() == 1);
        assertThat(done).isFalse();
        sent.get(0).ack();

        await().atMost(Duration.ofSeconds(2)).untilTrue(done);
        assertThat(store.records).isEmpty();
    }

    @Test
    void withoutAHook_aNackWritesTheRecordForTheRelay() {
        emitter(false, Duration.ofSeconds(5), Duration.ofMinutes(3), true);
        AtomicBoolean done = new AtomicBoolean();
        emitter.send("a").subscribe().with(v -> done.set(true));
        await().atMost(Duration.ofSeconds(2)).until(() -> sent.size() == 1);

        sent.get(0).nack(new RuntimeException("broker down"));

        await().atMost(Duration.ofSeconds(2)).untilTrue(done);
        assertThat(store.only().getClaimedBy()).isNull();
    }

    @Test
    void withoutAHook_noOutcomeWritesTheRecordHeld_andAnAckDeletesIt() {
        emitter(false, SHORT_WAIT, Duration.ofMinutes(3), true).sendAndAwait("a");

        assertThat(store.only().getClaimedBy()).startsWith(HoldingWriter.HOLDER_PREFIX);
        sent.get(0).ack();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(store.records).isEmpty());
    }

    @Test
    void withoutAHook_anAckBeforeTheWriteIsCommittedEndsTheHoldLater() {
        emitter(false, SHORT_WAIT, Duration.ofMinutes(3), true, Duration.ofSeconds(3));
        // A Hibernate Reactive transaction that commits after the outcome: ending the hold finds no record at first.
        store.invisible.set(true);
        emitter.sendAndAwait("a");
        sent.get(0).ack();
        await().pollDelay(Duration.ofMillis(200)).atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(store.endHoldMisses).isPositive());

        store.invisible.set(false);
        // Retried at the next renewal, a third of the 3 s hold.
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(store.records).isEmpty());
    }

    @Test
    void aStoreThatCannotHoldRecordsIsRefused() {
        OutboxConfig config = new OutboxConfig(null, null, 100, -1, Duration.ofSeconds(1), Duration.ofMinutes(1),
                Duration.ofSeconds(5), Duration.ofSeconds(30), "none", "delete", 1024, false,
                Duration.ofDays(7), Duration.ofHours(1), "optimistic", SHORT_WAIT, Duration.ofMinutes(3), null);

        assertThatThrownBy(() -> new OutboxEmitterImpl<String>("orders",
                new InMemoryOutboxStore(Clock.systemUTC(), "relay"), new StringMapper(), null, List.of(), null, config))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(HoldingWriter.class.getName());
    }

    @Test
    void withoutASubscriberTheRecordIsWrittenAtOnce() {
        emitter(false, SHORT_WAIT, Duration.ofMinutes(3), false).sendAndAwait("a");

        assertThat(store.only().getClaimedBy()).isNull();
    }

    // --- Test doubles ---

    static class StringMapper implements OutboxRecordMapper {
        @Override
        public OutboxRecord toRecord(String channel, Message<?> message) {
            OutboxRecord record = new OutboxRecord();
            record.setChannel(channel);
            record.setPayload(String.valueOf(message.getPayload()).getBytes(StandardCharsets.UTF_8));
            record.setPayloadType(String.class.getName());
            return record;
        }

        @Override
        public Message<?> toMessage(OutboxRecord record, Type payloadType) {
            return Message.of(new String(record.getPayload(), StandardCharsets.UTF_8),
                    org.eclipse.microprofile.reactive.messaging.Metadata.of(OutboxMetadata.withId(record.getId())));
        }
    }

    /** A store whose commit hooks run when the test commits or rolls back. */
    static class TxStore implements OutboxStore, HoldingWriter {

        /** By seq, which the store assigns at insert, like the identity column. */
        final Map<Long, OutboxRecord> records = new ConcurrentHashMap<>();
        private final AtomicLong nextSeq = new AtomicLong(1);
        final List<CommitHook> hooks = new CopyOnWriteArrayList<>();
        final AtomicBoolean inactive = new AtomicBoolean();
        /** Writes stay invisible to endHold, like an uncommitted transaction. */
        final AtomicBoolean invisible = new AtomicBoolean();
        volatile int endHoldMisses;
        private final boolean jta;

        TxStore(boolean jta) {
            this.jta = jta;
        }

        OutboxRecord only() {
            assertThat(records).hasSize(1);
            return records.values().iterator().next();
        }

        void commit() {
            commit(() -> {
            });
        }

        /** Commits, running {@code beforeAfterCompletion} once the records are written. */
        void commit(Runnable beforeAfterCompletion) {
            for (CommitHook hook : hooks) {
                OutboxRecord record = hook.beforeCommit();
                if (record != null) {
                    insert(record);
                }
            }
            beforeAfterCompletion.run();
            hooks.forEach(h -> h.afterCompletion(true));
            hooks.clear();
        }

        void rollback() {
            hooks.forEach(h -> h.afterCompletion(false));
            hooks.clear();
        }

        @Override
        public boolean hookCommit(CommitHook hook) {
            if (!jta) {
                return false;
            }
            if (inactive.get()) {
                throw new IllegalStateException("The transaction is not active");
            }
            hooks.add(hook);
            return true;
        }

        @Override
        public Uni<Void> write(OutboxWrite request) {
            OutboxRecord record = request.record();
            Runnable afterCommit = request.afterCommit();
            insert(record);
            afterCommit.run();
            return Uni.createFrom().voidItem();
        }

        private void insert(OutboxRecord record) {
            record.setSeq(nextSeq.getAndIncrement());
            records.put(record.getSeq(), record);
        }

        @Override
        public Uni<Void> renewHolds(Collection<Long> seqs, String holder, Duration hold) {
            Instant until = Instant.now().plus(hold);
            for (Long seq : seqs) {
                OutboxRecord r = records.get(seq);
                if (r != null && holder.equals(r.getClaimedBy())) {
                    r.setClaimedUntil(until);
                }
            }
            return Uni.createFrom().voidItem();
        }

        @Override
        public synchronized Uni<Boolean> endHold(long seq, String holder, boolean delivered, boolean keep) {
            OutboxRecord r = invisible.get() ? null : records.get(seq);
            if (r == null || !holder.equals(r.getClaimedBy()) || !r.getClaimedUntil().isAfter(Instant.now())) {
                endHoldMisses++;
                return Uni.createFrom().item(false);
            }
            if (delivered && !keep) {
                records.remove(seq);
            } else {
                if (delivered) {
                    r.setStatus(OutboxRecord.STATUS_SENT);
                }
                r.setClaimedBy(null);
                r.setClaimedUntil(null);
            }
            return Uni.createFrom().item(true);
        }

        @Override
        public Uni<List<OutboxRecord>> claim(ClaimRequest request) {
            return Uni.createFrom().item(List.of());
        }

        @Override
        public Uni<Void> delivered(OutboxRecord record, boolean keep) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> retry(OutboxRecord record, Instant nextAttempt, Throwable failure) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> park(OutboxRecord record, Throwable failure) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> release(List<OutboxRecord> records) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> renewClaims(List<UUID> recordIds, Duration lease) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Boolean> acquireLease(Duration lease) {
            return holdLease(lease, true);
        }

        @Override
        public Uni<Boolean> renewLease(Duration lease) {
            return holdLease(lease, false);
        }

        @Override
        public Uni<Void> releaseLease() {
            return holdLease(Duration.ZERO, false).replaceWithVoid();
        }

        private Uni<Boolean> holdLease(Duration lease, boolean acquire) {
            return Uni.createFrom().item(true);
        }

        @Override
        public Uni<OutboxStats> stats() {
            return Uni.createFrom().nullItem();
        }

        @Override
        public Uni<Integer> purge(Instant sentBefore) {
            return Uni.createFrom().item(0);
        }
    }
}
