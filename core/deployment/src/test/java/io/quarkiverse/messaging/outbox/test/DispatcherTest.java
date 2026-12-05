package io.quarkiverse.messaging.outbox.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.lang.reflect.Type;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import org.eclipse.microprofile.reactive.messaging.Message;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkiverse.messaging.outbox.runtime.OutboxConfig;
import io.quarkiverse.messaging.outbox.runtime.relay.Dispatcher;
import io.quarkiverse.messaging.outbox.runtime.relay.OrderingPolicy;
import io.quarkiverse.messaging.outbox.spi.OutboxDelivery;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordMapper;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordSink;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordSource;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.AssertSubscriber;

/**
 * The dispatcher on its own: no store, no Vert.x. Actions run inline, and timers fire when the test says so.
 */
class DispatcherTest {

    /** Remembers what the dispatcher reported. */
    static class FakeSource implements OutboxRecordSource {
        final List<String> events = new ArrayList<>();

        @Override
        public Uni<Void> delivered(OutboxRecord record) {
            events.add("delivered " + payload(record));
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> failed(OutboxRecord record, Instant nextAttempt, Throwable failure) {
            events.add("failed " + payload(record));
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> parked(OutboxRecord record, Throwable failure) {
            events.add("parked " + payload(record));
            return Uni.createFrom().voidItem();
        }

        @Override
        public void released(List<OutboxRecord> records) {
            records.forEach(r -> events.add("released " + payload(r)));
        }

        @Override
        public void capacityAvailable() {
        }

        @Override
        public void start(OutboxRecordSink sink, Listener listener) {
        }

        @Override
        public void stop() {
        }

        @Override
        public Uni<Void> close(List<OutboxRecord> unsent) {
            return Uni.createFrom().voidItem();
        }
    }

    static class StringMapper implements OutboxRecordMapper {
        @Override
        public OutboxRecord toRecord(String channel, Message<?> message) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Message<?> toMessage(OutboxRecord record, Type payloadType) {
            return Message.of(payload(record));
        }
    }

    static String payload(OutboxRecord record) {
        return new String(record.getPayload());
    }

    static OutboxRecord record(String payload, String key) {
        OutboxRecord r = new OutboxRecord();
        r.setId(UUID.randomUUID());
        r.setChannel("test-channel");
        r.setPayload(payload.getBytes());
        r.setMsgKey(key);
        return r;
    }

    FakeSource source;
    List<Runnable> timers;
    AssertSubscriber<Message<?>> downstream;

    @BeforeEach
    void setUp() {
        source = new FakeSource();
        timers = new ArrayList<>();
    }

    /** The timers fire by hand: waits until the backoff of the record, jitter included, has passed. */
    private static void awaitRetryDue(OutboxRecord record) {
        await().atMost(Duration.ofSeconds(5)).until(() -> !record.getNextAttemptAt().isAfter(Instant.now()));
    }

    private Dispatcher dispatcher(OrderingPolicy policy, int maxAttempts) {
        // A 500 ms backoff keeps a retry in the future long enough for the test to see it scheduled.
        OutboxConfig config = new OutboxConfig(100, maxAttempts, Duration.ofMillis(500), Duration.ofMinutes(1),
                Duration.ofSeconds(5), Duration.ofSeconds(30), "unused", "delete", 1024);
        Dispatcher dispatcher = new Dispatcher(policy, config, new StringMapper(), List.of(), Clock.systemUTC(),
                "test-channel", Runnable::run, (delayMs, action) -> timers.add(action), source);
        downstream = Multi.createFrom().<Message<?>> emitter(dispatcher::start)
                .subscribe().withSubscriber(AssertSubscriber.create(100));
        return dispatcher;
    }

    private List<String> sent() {
        return downstream.getItems().stream().map(m -> String.valueOf(m.getPayload())).toList();
    }

    @Test
    void keyOrdering_oneRecordPerKeyAtATime() {
        Dispatcher dispatcher = dispatcher(OrderingPolicy.KEY, -1);

        dispatcher.accept(List.of(record("A-1", "A"), record("B-1", "B"), record("A-2", "A")));
        assertThat(sent()).containsExactly("A-1", "B-1");

        downstream.getItems().get(0).ack().toCompletableFuture().join();

        assertThat(sent()).containsExactly("A-1", "B-1", "A-2");
        assertThat(source.events).containsExactly("delivered A-1");
    }

    @Test
    void strictOrdering_nackedRecordIsRetriedBeforeTheNextOne() {
        Dispatcher dispatcher = dispatcher(OrderingPolicy.STRICT, -1);

        OutboxRecord first = record("m-1", null);
        dispatcher.accept(List.of(first, record("m-2", null)));
        downstream.getItems().get(0).nack(new RuntimeException("fail")).toCompletableFuture().join();

        // The retry is scheduled, and m-2 has not been sent.
        assertThat(sent()).containsExactly("m-1");
        assertThat(source.events).containsExactly("failed m-1");
        assertThat(timers).hasSize(1);

        awaitRetryDue(first);
        timers.get(0).run();
        assertThat(sent()).containsExactly("m-1", "m-1");

        downstream.getItems().get(1).ack().toCompletableFuture().join();
        assertThat(sent()).containsExactly("m-1", "m-1", "m-2");
    }

    @Test
    void keyOrdering_nackGivesBackTheRestOfTheGroup() {
        Dispatcher dispatcher = dispatcher(OrderingPolicy.KEY, -1);

        dispatcher.accept(List.of(record("A-1", "A"), record("A-2", "A")));
        downstream.getItems().get(0).nack(new RuntimeException("fail")).toCompletableFuture().join();

        assertThat(source.events).containsExactly("failed A-1", "released A-2");
        assertThat(dispatcher.busyGroups()).containsExactly("A");
    }

    @Test
    void noOrdering_nackGivesTheRecordBack() {
        Dispatcher dispatcher = dispatcher(OrderingPolicy.NONE, -1);

        dispatcher.accept(List.of(record("m-1", "A"), record("m-2", "A")));
        assertThat(sent()).containsExactly("m-1", "m-2");

        downstream.getItems().get(0).nack(new RuntimeException("fail")).toCompletableFuture().join();

        assertThat(source.events).containsExactly("failed m-1", "released m-1");
        assertThat(dispatcher.heldIds()).hasSize(1);
    }

    @Test
    void maxAttemptsParksTheRecordAndMovesOn() {
        Dispatcher dispatcher = dispatcher(OrderingPolicy.STRICT, 1);

        dispatcher.accept(List.of(record("m-1", null), record("m-2", null)));
        downstream.getItems().get(0).nack(new RuntimeException("fail")).toCompletableFuture().join();

        assertThat(source.events).containsExactly("parked m-1");
        assertThat(sent()).containsExactly("m-1", "m-2");
    }

    @Test
    void droppedRecordsIgnoreLateOutcomes() {
        Dispatcher dispatcher = dispatcher(OrderingPolicy.STRICT, -1);
        dispatcher.accept(List.of(record("m-1", null), record("m-2", null)));

        List<OutboxRecord> dropped = dispatcher.dropAll();
        assertThat(dropped).hasSize(2);
        assertThat(dispatcher.heldIds()).isEmpty();

        // A late ack still removes the record from the outbox, but nothing more is sent.
        downstream.getItems().get(0).ack().toCompletableFuture().join();
        assertThat(source.events).containsExactly("delivered m-1");
        assertThat(sent()).containsExactly("m-1");
    }

    // --- Delivery gate tests ---

    static class FakeDelivery implements OutboxDelivery {

        final List<String> sentRecords = new ArrayList<>();
        Set<Long> openResult = Set.of();
        Throwable openFailure;

        @Override
        public Uni<Set<Long>> open() {
            if (openFailure != null) {
                return Uni.createFrom().failure(openFailure);
            }
            return Uni.createFrom().item(openResult);
        }

        @Override
        public void send(OutboxRecord record, Message<?> message) {
            sentRecords.add(payload(record));
        }
    }

    static class FakeBatchedDelivery implements OutboxDelivery {

        final List<String> sentRecords = new ArrayList<>();
        final List<Message<?>> sentMessages = new ArrayList<>();
        final List<List<String>> committedBatches = new ArrayList<>();
        int abortCount;
        int roomLimit = Integer.MAX_VALUE;
        Throwable commitFailure;
        int sentInCurrentBatch;
        Set<Long> openResult = Set.of();
        int openCount;

        @Override
        public Uni<Set<Long>> open() {
            openCount++;
            sentInCurrentBatch = 0;
            return Uni.createFrom().item(openResult);
        }

        @Override
        public boolean batched() {
            return true;
        }

        @Override
        public void send(OutboxRecord record, Message<?> message) {
            sentRecords.add(payload(record));
            sentMessages.add(message);
            sentInCurrentBatch++;
            message.ack();
        }

        @Override
        public boolean hasRoomFor(OutboxRecord record) {
            return sentInCurrentBatch < roomLimit;
        }

        @Override
        public Uni<Void> commit(List<OutboxRecord> batch) {
            if (commitFailure != null) {
                Throwable err = commitFailure;
                commitFailure = null;
                return Uni.createFrom().failure(err);
            }
            committedBatches.add(batch.stream().map(DispatcherTest::payload).toList());
            sentInCurrentBatch = 0;
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> abort() {
            abortCount++;
            sentInCurrentBatch = 0;
            return Uni.createFrom().voidItem();
        }
    }

    private Dispatcher dispatcherWithDelivery(OrderingPolicy policy, int maxAttempts, FakeDelivery delivery) {
        OutboxConfig config = new OutboxConfig(100, maxAttempts, Duration.ofMillis(500), Duration.ofMinutes(1),
                Duration.ofSeconds(5), Duration.ofSeconds(30), "unused", "delete", 1024);
        Dispatcher dispatcher = new Dispatcher(policy, config, new StringMapper(), List.of(), Clock.systemUTC(),
                "test-channel", Runnable::run, (delayMs, action) -> timers.add(action), source);
        AtomicReference<Throwable> openFailed = new AtomicReference<>();
        dispatcher.start(delivery, openFailed::set);
        return dispatcher;
    }

    @Test
    void gate_holdsRecordsUntilOpen() {
        FakeDelivery delivery = new FakeDelivery();
        Dispatcher dispatcher = dispatcherWithDelivery(OrderingPolicy.STRICT, -1, delivery);

        dispatcher.accept(List.of(record("m-1", null), record("m-2", null)));

        // With Runnable::run context, the gate opens synchronously during accept()
        assertThat(delivery.sentRecords).containsExactly("m-1");
        assertThat(dispatcher.heldIds()).hasSize(2);
    }

    @Test
    void gate_skipSetSettlesWithoutSending() {
        FakeDelivery delivery = new FakeDelivery();
        OutboxRecord r1 = record("m-1", null);
        r1.setSeq(100);
        OutboxRecord r2 = record("m-2", null);
        r2.setSeq(200);
        OutboxRecord r3 = record("m-3", null);
        r3.setSeq(300);

        delivery.openResult = Set.of(100L, 300L);
        Dispatcher dispatcher = dispatcherWithDelivery(OrderingPolicy.NONE, -1, delivery);

        dispatcher.accept(List.of(r1, r2, r3));

        // Only m-2 should be sent; m-1 and m-3 are in the skip set
        assertThat(delivery.sentRecords).containsExactly("m-2");
        assertThat(source.events).containsExactly("delivered m-1", "delivered m-3");
    }

    @Test
    void gate_skipSetSettlesOrderedRecordHead() {
        FakeDelivery delivery = new FakeDelivery();
        OutboxRecord r1 = record("A-1", "A");
        r1.setSeq(100);
        OutboxRecord r2 = record("A-2", "A");
        r2.setSeq(200);

        delivery.openResult = Set.of(100L);
        Dispatcher dispatcher = dispatcherWithDelivery(OrderingPolicy.KEY, -1, delivery);

        dispatcher.accept(List.of(r1, r2));

        // A-1 is skipped, so the group advances to A-2
        assertThat(delivery.sentRecords).containsExactly("A-2");
        assertThat(source.events).containsExactly("delivered A-1");
    }

    @Test
    void gate_openFailureReportsToCallback() {
        FakeDelivery delivery = new FakeDelivery();
        delivery.openFailure = new RuntimeException("open failed");

        AtomicReference<Throwable> failureRef = new AtomicReference<>();
        OutboxConfig config = new OutboxConfig(100, -1, Duration.ofMillis(500), Duration.ofMinutes(1),
                Duration.ofSeconds(5), Duration.ofSeconds(30), "unused", "delete", 1024);
        Dispatcher dispatcher = new Dispatcher(OrderingPolicy.STRICT, config, new StringMapper(), List.of(),
                Clock.systemUTC(), "test-channel", Runnable::run, (delayMs, action) -> timers.add(action), source);
        dispatcher.start(delivery, failureRef::set);

        dispatcher.accept(List.of(record("m-1", null)));

        assertThat(failureRef.get()).isNotNull().hasMessage("open failed");
        assertThat(delivery.sentRecords).isEmpty();
    }

    @Test
    void delivery_sendIsCalledInsteadOfEmitter() {
        FakeDelivery delivery = new FakeDelivery();
        Dispatcher dispatcher = dispatcherWithDelivery(OrderingPolicy.NONE, -1, delivery);

        dispatcher.accept(List.of(record("m-1", null), record("m-2", null)));

        assertThat(delivery.sentRecords).containsExactly("m-1", "m-2");
    }

    // --- Batch mode tests ---

    private Dispatcher batchedDispatcher(OrderingPolicy policy, int maxAttempts, FakeBatchedDelivery delivery) {
        OutboxConfig config = new OutboxConfig(100, maxAttempts, Duration.ofMillis(500), Duration.ofMinutes(1),
                Duration.ofSeconds(5), Duration.ofSeconds(30), "unused", "delete", 1024);
        Dispatcher dispatcher = new Dispatcher(policy, config, new StringMapper(), List.of(), Clock.systemUTC(),
                "test-channel", Runnable::run, (delayMs, action) -> timers.add(action), source);
        dispatcher.start(delivery, failure -> {
        });
        return dispatcher;
    }

    @Test
    void batch_strictCommitsWhenAllSent() {
        FakeBatchedDelivery delivery = new FakeBatchedDelivery();
        Dispatcher dispatcher = batchedDispatcher(OrderingPolicy.STRICT, -1, delivery);

        dispatcher.accept(List.of(record("m-1", null), record("m-2", null), record("m-3", null)));

        // Strict ordering: m-1 sent first, ack triggers m-2, ack triggers m-3
        // After m-3 ack, all sent and acked → commit
        assertThat(delivery.sentRecords).containsExactly("m-1", "m-2", "m-3");
        assertThat(delivery.committedBatches).hasSize(1);
        assertThat(delivery.committedBatches.get(0)).containsExactly("m-1", "m-2", "m-3");
        // After commit, source.delivered called in bulk
        assertThat(source.events).containsExactly("delivered m-1", "delivered m-2", "delivered m-3");
    }

    @Test
    void batch_keyOrderingAllRecordsDelivered() {
        FakeBatchedDelivery delivery = new FakeBatchedDelivery();
        Dispatcher dispatcher = batchedDispatcher(OrderingPolicy.KEY, -1, delivery);

        OutboxRecord rA1 = record("A-1", "A");
        OutboxRecord rB1 = record("B-1", "B");
        OutboxRecord rA2 = record("A-2", "A");
        dispatcher.accept(List.of(rA1, rB1, rA2));

        // All three are sent and committed (batch boundaries depend on context scheduling)
        assertThat(delivery.sentRecords).containsExactlyInAnyOrder("A-1", "B-1", "A-2");
        List<String> allCommitted = delivery.committedBatches.stream().flatMap(List::stream).toList();
        assertThat(allCommitted).containsExactlyInAnyOrder("A-1", "B-1", "A-2");
    }

    @Test
    void batch_hasRoomForLimitsAndTriggersCommit() {
        FakeBatchedDelivery delivery = new FakeBatchedDelivery();
        delivery.roomLimit = 2;
        Dispatcher dispatcher = batchedDispatcher(OrderingPolicy.STRICT, -1, delivery);

        dispatcher.accept(List.of(record("m-1", null), record("m-2", null), record("m-3", null)));

        // With synchronous context: m-1 and m-2 sent, hasRoomFor=false for m-3 → first batch committed,
        // then m-3 sent and committed in a second batch
        assertThat(delivery.sentRecords).containsExactly("m-1", "m-2", "m-3");
        assertThat(delivery.committedBatches).hasSize(2);
        assertThat(delivery.committedBatches.get(0)).containsExactly("m-1", "m-2");
        assertThat(delivery.committedBatches.get(1)).containsExactly("m-3");
    }

    @Test
    void batch_abortRewindsOnNack() {
        FakeBatchedDelivery delivery = new FakeBatchedDelivery() {
            @Override
            public void send(OutboxRecord record, Message<?> message) {
                sentRecords.add(payload(record));
                sentMessages.add(message);
                sentInCurrentBatch++;
                // Don't auto-ack: let the test control ack/nack
            }
        };
        Dispatcher dispatcher = batchedDispatcher(OrderingPolicy.STRICT, -1, delivery);

        dispatcher.accept(List.of(record("m-1", null), record("m-2", null)));

        // m-1 sent
        assertThat(delivery.sentRecords).containsExactly("m-1");

        // Ack m-1 → m-2 sent
        delivery.sentMessages.get(0).ack().toCompletableFuture().join();
        assertThat(delivery.sentRecords).containsExactly("m-1", "m-2");

        // Nack m-2 → abort, rewind [m-1 (batch), m-2 (nacked)]
        delivery.sentMessages.get(1).nack(new RuntimeException("fail")).toCompletableFuture().join();

        assertThat(delivery.abortCount).isEqualTo(1);
        assertThat(source.events).containsExactly("failed m-2");
        assertThat(delivery.committedBatches).isEmpty();

        // After rewind, m-1 is re-sent (it was in the batch), m-2 waits for retry
        assertThat(delivery.sentRecords).containsExactly("m-1", "m-2", "m-1");
    }

    /** A batched delivery that nacks the n-th send and acks every other one at once. */
    static class NackNthDelivery extends FakeBatchedDelivery {
        final int nackAt;
        int sendCount;

        NackNthDelivery(int nackAt) {
            this.nackAt = nackAt;
        }

        @Override
        public void send(OutboxRecord record, Message<?> message) {
            sentRecords.add(payload(record));
            sentMessages.add(message);
            sentInCurrentBatch++;
            if (++sendCount == nackAt) {
                message.nack(new RuntimeException("fail"));
            } else {
                message.ack();
            }
        }
    }

    @Test
    void batch_nackedRecordIsSentOnceAfterItsRetry() {
        NackNthDelivery delivery = new NackNthDelivery(2);
        Dispatcher dispatcher = batchedDispatcher(OrderingPolicy.STRICT, -1, delivery);

        OutboxRecord second = record("m-2", null);
        dispatcher.accept(List.of(record("m-1", null), second, record("m-3", null)));

        // m-2 is nacked: the batch [m-1] is aborted, m-1 is sent again and committed, m-2 waits for its retry.
        assertThat(delivery.sentRecords).containsExactly("m-1", "m-2", "m-1");
        assertThat(delivery.committedBatches).containsExactly(List.of("m-1"));
        assertThat(timers).hasSize(1);

        awaitRetryDue(second);
        timers.get(0).run();

        // m-2 goes once, then m-3.
        assertThat(delivery.sentRecords).containsExactly("m-1", "m-2", "m-1", "m-2", "m-3");
        assertThat(delivery.committedBatches).containsExactly(List.of("m-1"), List.of("m-2", "m-3"));
        assertThat(source.events).containsExactly("failed m-2", "delivered m-1", "delivered m-2", "delivered m-3");
        assertThat(dispatcher.heldIds()).isEmpty();
    }

    @Test
    void batch_parkedRecordLeavesItsGroup() {
        NackNthDelivery delivery = new NackNthDelivery(1);
        Dispatcher dispatcher = batchedDispatcher(OrderingPolicy.STRICT, 1, delivery);

        dispatcher.accept(List.of(record("m-1", null), record("m-2", null)));

        assertThat(delivery.sentRecords).containsExactly("m-1", "m-2");
        assertThat(delivery.committedBatches).containsExactly(List.of("m-2"));
        assertThat(source.events).containsExactly("parked m-1", "delivered m-2");
        assertThat(dispatcher.heldIds()).isEmpty();
    }

    @Test
    void batch_ackOfAnAbortedSendDoesNotJoinTheNextBatch() {
        FakeBatchedDelivery delivery = new FakeBatchedDelivery() {
            @Override
            public void send(OutboxRecord record, Message<?> message) {
                sentRecords.add(payload(record));
                sentMessages.add(message);
                sentInCurrentBatch++;
                // Don't auto-ack: let the test control ack/nack
            }
        };
        Dispatcher dispatcher = batchedDispatcher(OrderingPolicy.KEY, -1, delivery);

        dispatcher.accept(List.of(record("A-1", "A"), record("B-1", "B")));
        assertThat(delivery.sentRecords).containsExactly("A-1", "B-1");

        // B-1 is nacked while A-1 is in flight: the batch is aborted and A-1 is sent again.
        delivery.sentMessages.get(1).nack(new RuntimeException("fail")).toCompletableFuture().join();
        assertThat(delivery.abortCount).isEqualTo(1);
        assertThat(delivery.sentRecords).containsExactly("A-1", "B-1", "A-1");

        // The ack of the aborted send only means it is no longer in flight.
        delivery.sentMessages.get(0).ack().toCompletableFuture().join();
        assertThat(delivery.committedBatches).isEmpty();

        // The ack of the new send commits A-1 once.
        delivery.sentMessages.get(2).ack().toCompletableFuture().join();
        assertThat(delivery.committedBatches).containsExactly(List.of("A-1"));
        assertThat(source.events).containsExactly("failed B-1", "delivered A-1");
    }

    @Test
    void batch_onlyNackedRecordCountsAttempt() {
        FakeBatchedDelivery delivery = new FakeBatchedDelivery() {
            int sendCount;

            @Override
            public void send(OutboxRecord record, Message<?> message) {
                sentRecords.add(payload(record));
                sentMessages.add(message);
                sentInCurrentBatch++;
                sendCount++;
                if (sendCount == 2) {
                    // Nack the second send (m-2)
                    message.nack(new RuntimeException("fail"));
                } else {
                    message.ack();
                }
            }
        };
        Dispatcher dispatcher = batchedDispatcher(OrderingPolicy.KEY, 3, delivery);

        OutboxRecord rA = record("A-1", "A");
        OutboxRecord rB = record("B-1", "B");
        dispatcher.accept(List.of(rA, rB));

        // A-1 acked, B-1 nacked → abort, rewind
        // B-1 has 1 attempt, A-1 has 0 attempts
        assertThat(rA.getAttempts()).isZero();
        assertThat(rB.getAttempts()).isEqualTo(1);
    }

    @Test
    void batch_failedCommitReopensTheDeliveryAfterABackoff() {
        FakeBatchedDelivery delivery = new FakeBatchedDelivery();
        delivery.commitFailure = new RuntimeException("commit failed");
        Dispatcher dispatcher = batchedDispatcher(OrderingPolicy.STRICT, -1, delivery);

        dispatcher.accept(List.of(record("m-1", null)));

        // m-1 sent and acked → commit fails: its outcome is unknown, so nothing is aborted or sent again yet.
        assertThat(delivery.abortCount).isZero();
        assertThat(delivery.committedBatches).isEmpty();
        assertThat(delivery.sentRecords).containsExactly("m-1");
        assertThat(source.events).isEmpty();
        assertThat(timers).hasSize(1);

        // After the backoff the delivery is opened again. It does not have m-1, so m-1 is sent and committed.
        timers.get(0).run();
        assertThat(delivery.openCount).isEqualTo(2);
        assertThat(delivery.sentRecords).containsExactly("m-1", "m-1");
        assertThat(delivery.committedBatches).containsExactly(List.of("m-1"));
        assertThat(source.events).containsExactly("delivered m-1");
    }

    @Test
    void batch_sendFailureReportedByCommitRetriesThatRecordInItsPlace() {
        FakeBatchedDelivery delivery = new FakeBatchedDelivery();
        OutboxRecord r1 = record("m-1", null);
        OutboxRecord r2 = record("m-2", null);
        OutboxRecord r3 = record("m-3", null);
        // The delivery acked every record, then learns at commit that m-2 did not make it.
        delivery.commitFailure = new OutboxDelivery.SendFailedException(r2, new RuntimeException("record too large"));
        Dispatcher dispatcher = batchedDispatcher(OrderingPolicy.STRICT, -1, delivery);

        dispatcher.accept(List.of(r1, r2, r3));

        // m-2 counts an attempt, the batch is aborted, m-1 goes again and is committed alone.
        assertThat(r2.getAttempts()).isEqualTo(1);
        assertThat(r1.getAttempts()).isZero();
        assertThat(delivery.abortCount).isEqualTo(1);
        assertThat(delivery.openCount).isEqualTo(1);
        assertThat(delivery.sentRecords).containsExactly("m-1", "m-2", "m-3", "m-1");
        assertThat(delivery.committedBatches).containsExactly(List.of("m-1"));
        assertThat(timers).hasSize(1);

        awaitRetryDue(r2);
        timers.get(0).run();

        assertThat(delivery.sentRecords).containsExactly("m-1", "m-2", "m-3", "m-1", "m-2", "m-3");
        assertThat(delivery.committedBatches).containsExactly(List.of("m-1"), List.of("m-2", "m-3"));
        assertThat(source.events).containsExactly("failed m-2", "delivered m-1", "delivered m-2", "delivered m-3");
    }

    @Test
    void batch_failedCommitThatWentThroughIsNotSentAgain() {
        FakeBatchedDelivery delivery = new FakeBatchedDelivery();
        delivery.commitFailure = new RuntimeException("commit timed out");
        OutboxRecord r1 = record("m-1", null);
        r1.setSeq(7);
        OutboxRecord r2 = record("m-2", null);
        r2.setSeq(8);
        OutboxConfig config = new OutboxConfig(100, -1, Duration.ofMillis(500), Duration.ofMinutes(1),
                Duration.ofSeconds(5), Duration.ofSeconds(30), "unused", "delete", 1024);
        Dispatcher dispatcher = new Dispatcher(OrderingPolicy.STRICT, config, new StringMapper(), List.of(),
                Clock.systemUTC(), "test-channel", Runnable::run, (delayMs, action) -> timers.add(action), source);
        List<Long> recovered = new ArrayList<>();
        dispatcher.start(delivery, failure -> {
        }, seqs -> {
            recovered.addAll(seqs);
            return Uni.createFrom().voidItem();
        });

        dispatcher.accept(List.of(r1, r2));
        assertThat(delivery.sentRecords).containsExactly("m-1", "m-2");
        assertThat(delivery.committedBatches).isEmpty();

        // The commit did go through: the destination reports both records when the delivery is opened again.
        delivery.openResult = Set.of(7L, 8L);
        timers.get(0).run();

        assertThat(recovered).containsExactlyInAnyOrder(7L, 8L);
        assertThat(delivery.sentRecords).containsExactly("m-1", "m-2");
        assertThat(delivery.committedBatches).isEmpty();
        assertThat(source.events).containsExactly("delivered m-1", "delivered m-2");
        assertThat(dispatcher.heldIds()).isEmpty();
    }

    @Test
    void batch_deleteCompletesBeforeNextBatch() {
        FakeBatchedDelivery delivery = new FakeBatchedDelivery();
        delivery.roomLimit = 1;
        Dispatcher dispatcher = batchedDispatcher(OrderingPolicy.STRICT, -1, delivery);

        dispatcher.accept(List.of(record("m-1", null), record("m-2", null)));

        // m-1 sent → acked → hasRoomFor=false → commit → delete → then m-2 starts
        assertThat(delivery.committedBatches).hasSize(2);
        assertThat(delivery.committedBatches.get(0)).containsExactly("m-1");
        assertThat(delivery.committedBatches.get(1)).containsExactly("m-2");
        assertThat(source.events).containsExactly("delivered m-1", "delivered m-2");
    }

    @Test
    void batch_fencedHandledAsLostAccess() {
        FakeDelivery delivery = new FakeDelivery();
        Dispatcher dispatcher = dispatcherWithDelivery(OrderingPolicy.STRICT, -1, delivery);

        // Fencing is handled by the delivery calling lostAccess() on the context.
        // The dispatcher's dropAll() resets everything. This test verifies that
        // dropAll resets batch state.
        dispatcher.accept(List.of(record("m-1", null)));
        List<OutboxRecord> dropped = dispatcher.dropAll();
        assertThat(dropped).hasSize(1);
        assertThat(dispatcher.heldIds()).isEmpty();
    }
}
