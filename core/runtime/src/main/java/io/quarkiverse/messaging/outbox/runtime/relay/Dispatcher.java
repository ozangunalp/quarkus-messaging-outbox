package io.quarkiverse.messaging.outbox.runtime.relay;

import java.lang.reflect.Type;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;

import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;
import org.jboss.logging.Logger;

import io.quarkiverse.messaging.outbox.OutboxMetadata;
import io.quarkiverse.messaging.outbox.runtime.OutboxConfig;
import io.quarkiverse.messaging.outbox.spi.OutboxDelivery;
import io.quarkiverse.messaging.outbox.spi.OutboxMetadataConverter;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordMapper;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordSink;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordSource;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.MultiEmitter;

/**
 * Sends records downstream and reports each outcome to the {@link OutboxRecordSource}.
 * <p>
 * Records are sent through an {@link OutboxDelivery}. The default {@link ChannelDelivery} forwards them to the
 * channel's connector through its {@link MultiEmitter}. A custom delivery can send directly to a broker.
 * <p>
 * Ordered records go through a {@link KeyGroup}, which sends one at a time and retries a failed one in place.
 * Unordered records are sent as they arrive. The {@link OrderingPolicy} decides which is which.
 * <p>
 * <b>Batch mode.</b> When the delivery is {@linkplain OutboxDelivery#batched() batched}, acks are tentative:
 * the record moves into the open batch and its group advances. The batch is committed atomically when nothing
 * is in flight and either nothing is ready to send or the batch is full. A nack or a failed commit aborts the
 * batch and rewinds its records into their groups.
 * <p>
 * Not thread-safe: every method runs on the relay's context. Ack and nack calls arrive on other threads and
 * are moved onto that context first.
 */
public final class Dispatcher implements OutboxRecordSink, KeyGroup.GroupListener {

    /** Runs an action on the relay's context after a delay. */
    public interface Timer {
        void after(long delayMs, Runnable action);
    }

    private static final Logger log = Logger.getLogger(Dispatcher.class);

    /** A record that keeps being nacked is logged as a warning again every this many attempts. */
    static final int WARN_EVERY_ATTEMPTS = 10;

    private final OrderingPolicy policy;
    private final OutboxConfig config;
    private final OutboxRecordMapper mapper;
    private final List<OutboxMetadataConverter> metadataConverters;
    private final Clock clock;
    private final String channel;
    private final Executor context;
    private final Timer timer;
    private final OutboxRecordSource source;

    private OutboxDelivery delivery;
    private boolean stopped = true;
    /**
     * Changes every time the held records are dropped. Timers and ack or nack callbacks remember the value
     * they were created with, and do nothing if it has changed since.
     */
    private long generation;
    /** Messages sent downstream whose ack or nack has not been fully handled yet. */
    private int awaitingAck;
    private Runnable whenIdle;
    /** Records accepted and not finished: queued in a group, waiting for a retry, or sent downstream. */
    private final Map<UUID, OutboxRecord> held = new HashMap<>();
    private final Map<String, KeyGroup> groups = new HashMap<>();

    /** Whether the delivery is open, and so ready to send. */
    private enum Gate {
        CLOSED,
        /** {@link OutboxDelivery#open()} is in flight. */
        OPENING,
        OPEN
    }

    private Gate gate = Gate.CLOSED;
    /** Seqs of records the destination already has: settled instead of sent. */
    private Set<Long> skipSeqs = Set.of();
    /** Unordered records accepted while the gate was closed. */
    private List<OutboxRecord> pendingUnordered = new ArrayList<>();
    /** Called when {@link OutboxDelivery#open()} fails. */
    private Consumer<Throwable> onOpenFailed;

    // --- Batch mode state ---

    /** Whether the delivery groups sends into atomic batches. */
    private boolean batched;
    /** Records tentatively acked in the current batch. */
    private final List<OutboxRecord> batch = new ArrayList<>();

    /** Where the open batch stands. */
    private enum BatchPhase {
        /** Records are sent into it. */
        FILLING,
        /** It is being committed, then its records deleted from the outbox. */
        COMMITTING,
        /** It is being aborted: from the failure that caused it until its records are rewound. */
        ABORTING
    }

    private BatchPhase phase = BatchPhase.FILLING;
    /**
     * Changes every time a batch is aborted. An ack or nack remembers the value of its send, and an outcome for a
     * send of an aborted batch only counts it as no longer in flight: its record is sent again after the rewind.
     */
    private long batchEpoch;
    /** Whether the recovery delete (store.delivered for skip seqs) has not completed yet. */
    private boolean recoveryPending;
    /** Deletes the skip seqs from the outbox after recovery. Null when recovery is not needed. */
    private Function<Set<Long>, Uni<Void>> recoveryAction;

    public Dispatcher(OrderingPolicy policy, OutboxConfig config, OutboxRecordMapper mapper,
            List<OutboxMetadataConverter> metadataConverters, Clock clock, String channel, Executor context,
            Timer timer, OutboxRecordSource source) {
        this.policy = policy;
        this.config = config;
        this.mapper = mapper;
        this.metadataConverters = metadataConverters;
        this.clock = clock;
        this.channel = channel;
        this.context = context;
        this.timer = timer;
        this.source = source;
    }

    // --- Lifecycle ---

    /**
     * Starts sending through the given delivery.
     *
     * @param recoveryAction deletes skip-set seqs from the outbox, for batched deliveries; may be {@code null}
     */
    public void start(OutboxDelivery delivery, Consumer<Throwable> onOpenFailed,
            Function<Set<Long>, Uni<Void>> recoveryAction) {
        dropAll();
        this.delivery = delivery;
        this.onOpenFailed = onOpenFailed;
        this.batched = delivery.batched();
        this.recoveryAction = recoveryAction;
        this.stopped = false;
        this.gate = Gate.CLOSED;
        this.skipSeqs = Set.of();
        this.pendingUnordered = new ArrayList<>();
    }

    /** Starts sending through the given delivery, without recovery. */
    public void start(OutboxDelivery delivery, Consumer<Throwable> onOpenFailed) {
        start(delivery, onOpenFailed, null);
    }

    /** Starts sending to a new downstream subscriber, using the default channel delivery. */
    public void start(MultiEmitter<? super Message<?>> emitter) {
        start(new ChannelDelivery(emitter::emit), failure -> {
        });
    }

    /** Stops sending new records. Messages already sent can still be acked or nacked. */
    public void stop() {
        stopped = true;
    }

    /** Runs the action once no sent message is waiting for its ack or nack. */
    public void whenIdle(Runnable action) {
        if (awaitingAck == 0 && phase != BatchPhase.COMMITTING) {
            action.run();
        } else {
            whenIdle = action;
        }
    }

    /**
     * Forgets every held record and returns them. Pending retries and late acks or nacks for these records
     * are ignored from now on.
     */
    public List<OutboxRecord> dropAll() {
        generation++;
        List<OutboxRecord> dropped = new ArrayList<>(held.values());
        held.clear();
        groups.clear();
        awaitingAck = 0;
        gate = Gate.CLOSED;
        skipSeqs = Set.of();
        pendingUnordered.clear();
        batch.clear();
        phase = BatchPhase.FILLING;
        batchEpoch++;
        recoveryPending = false;
        runWhenIdle();
        return dropped;
    }

    // --- OutboxRecordSink: records coming in ---

    @Override
    public int remainingCapacity() {
        return policy.maxHeld(config) - held.size();
    }

    @Override
    public Set<String> busyGroups() {
        return Set.copyOf(groups.keySet());
    }

    @Override
    public List<UUID> heldIds() {
        return List.copyOf(held.keySet());
    }

    @Override
    public void accept(List<OutboxRecord> records) {
        Set<KeyGroup> touched = new LinkedHashSet<>();
        for (OutboxRecord record : records) {
            if (held.putIfAbsent(record.getId(), record) != null) {
                continue; // already here
            }
            String groupName = batched ? batchGroupOf(record) : policy.groupOf(record);
            if (groupName == null) {
                if (gate == Gate.OPEN) {
                    emit(null, record);
                } else {
                    pendingUnordered.add(record);
                }
            } else {
                KeyGroup group = groups.computeIfAbsent(groupName, name -> new KeyGroup(name, clock, this::runAt, this));
                group.add(record);
                touched.add(group);
            }
        }
        if (gate == Gate.OPEN) {
            touched.forEach(KeyGroup::start);
        } else if (gate == Gate.CLOSED) {
            openGate();
        }
    }

    /**
     * The group of a record in batch mode, where every record has one, so that an abort can rewind it. A batched
     * delivery refuses {@code ordering=none}, so the records without a group are the keyless ones of a {@code key}
     * channel: they share one group, and are sent one after another, in seq order.
     */
    private String batchGroupOf(OutboxRecord record) {
        String groupName = policy.groupOf(record);
        return groupName == null ? "" : groupName;
    }

    // --- Gate ---

    private void openGate() {
        gate = Gate.OPENING;
        long gen = generation;
        delivery.open().emitOn(context).subscribe().with(
                seqs -> {
                    if (gen != generation) {
                        return;
                    }
                    gate = Gate.OPEN;
                    skipSeqs = seqs;
                    if (batched && !seqs.isEmpty() && recoveryAction != null) {
                        startRecovery(gen, seqs);
                    }
                    List<OutboxRecord> pending = pendingUnordered;
                    pendingUnordered = new ArrayList<>();
                    for (OutboxRecord record : pending) {
                        if (held.containsKey(record.getId())) {
                            emit(null, record);
                        }
                    }
                    new ArrayList<>(groups.values()).forEach(KeyGroup::start);
                },
                failure -> {
                    if (gen != generation) {
                        return;
                    }
                    gate = Gate.CLOSED;
                    onOpenFailed.accept(failure);
                });
    }

    private void startRecovery(long gen, Set<Long> seqs) {
        recoveryPending = true;
        recoveryAction.apply(seqs).emitOn(context).subscribe().with(
                v -> {
                    if (gen == generation) {
                        recoveryPending = false;
                        tryCommit();
                    }
                },
                e -> {
                    if (gen == generation) {
                        log.warnf(e, "Outbox recovery delete failed on channel '%s', retrying", channel);
                        timer.after(config.backoffInitial().toMillis(), () -> {
                            if (gen == generation) {
                                startRecovery(gen, seqs);
                            }
                        });
                    }
                });
    }

    // --- Records going out ---

    /** Schedules a group's retry. It is skipped if the held records were dropped in the meantime. */
    private void runAt(Instant when, Runnable action) {
        long gen = generation;
        long delayMs = Math.max(1, Duration.between(clock.instant(), when).toMillis());
        timer.after(delayMs, () -> {
            if (gen == generation) {
                action.run();
            }
        });
    }

    /** Sends one record downstream. {@code group} is {@code null} for an unordered record. */
    @Override
    public void emit(KeyGroup group, OutboxRecord record) {
        if (stopped) {
            return; // the record stays held and is given back when the relay shuts down
        }
        if (gate != Gate.OPEN) {
            // The delivery is being opened again after a failed commit: the groups start once it is open.
            if (group != null) {
                group.pause();
            }
            return;
        }
        if (skipSeqs.contains(record.getSeq())) {
            settleSkipped(group, record);
            return;
        }
        if (batched && phase != BatchPhase.FILLING) {
            // The transaction is closing: the group sends again once the batch is committed or rewound.
            if (group != null) {
                group.pause();
            }
            return;
        }
        if (batched && !delivery.hasRoomFor(record)) {
            if (group != null) {
                group.pause();
            }
            tryCommit();
            return;
        }
        Message<?> message = toMessage(record);
        if (message == null) {
            finished(group, record); // could not be mapped and was parked
            return;
        }
        awaitingAck++;
        delivery.send(record, withAckAndNack(message, group, record));
    }

    private void settleSkipped(KeyGroup group, OutboxRecord record) {
        awaitingAck++;
        thenOnContext(generation, source.delivered(record), new CompletableFuture<>(),
                "record the delivery of skipped", record, () -> finished(group, record));
    }

    @SuppressWarnings("unchecked")
    private Message<?> withAckAndNack(Message<?> message, KeyGroup group, OutboxRecord record) {
        long gen = generation;
        long epoch = batchEpoch;
        boolean tentative = batched;
        // A message is settled once: a second ack or nack on the same message is ignored.
        AtomicBoolean settled = new AtomicBoolean();
        return ((Message<Object>) message)
                .withAck(() -> onContextOnce(settled, done -> onAck(gen, epoch, tentative, group, record, done)))
                .withNack(error -> onContextOnce(settled, done -> onNack(gen, epoch, group, record, error, done)));
    }

    private CompletableFuture<Void> onContextOnce(AtomicBoolean settled, Consumer<CompletableFuture<Void>> action) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        if (settled.compareAndSet(false, true)) {
            context.execute(() -> action.accept(done));
        } else {
            done.complete(null);
        }
        return done;
    }

    // --- Outcomes ---

    private void onAck(long gen, long epoch, boolean tentative, KeyGroup group, OutboxRecord record,
            CompletableFuture<Void> done) {
        if (gen != generation) {
            if (tentative) {
                // The record only joined a transaction, which the delivery aborted when it was closed: keep it.
                done.complete(null);
                return;
            }
            source.delivered(record).emitOn(context).subscribe().with(v -> done.complete(null), e -> done.complete(null));
            return;
        }
        if (batched) {
            if (epoch != batchEpoch) {
                staleBatchOutcome(done);
                return;
            }
            onBatchAck(group, record, done);
            return;
        }
        thenOnContext(gen, source.delivered(record), done, "record the delivery of", record,
                () -> finished(group, record));
    }

    private void onBatchAck(KeyGroup group, OutboxRecord record, CompletableFuture<Void> done) {
        awaitingAck--;
        batch.add(record);
        done.complete(null);
        if (group != null) {
            group.headSent();
            // don't remove an empty group: records may be rewound into it after abort
        }
        tryCommit();
    }

    private void onNack(long gen, long epoch, KeyGroup group, OutboxRecord record, Throwable error,
            CompletableFuture<Void> done) {
        if (gen != generation) {
            done.complete(null);
            return;
        }
        if (batched) {
            if (epoch != batchEpoch) {
                staleBatchOutcome(done);
                return;
            }
            onBatchNack(gen, group, record, error, done);
            return;
        }
        Failure failure = countFailure(record, error);
        if (failure.parked()) {
            thenOnContext(gen, failure.recorded(), done, "park", record, () -> finished(group, record));
        } else {
            thenOnContext(gen, failure.recorded(), done, "record the failed attempt of", record,
                    () -> retryLater(group, record, failure.nextAttempt()));
        }
    }

    /**
     * The outcome of a send that belongs to an aborted batch. Its record stayed at the head of its group, and the
     * rewind sends it again, so only the in-flight count changes.
     */
    private void staleBatchOutcome(CompletableFuture<Void> done) {
        awaitingAck--;
        done.complete(null);
        runWhenIdle();
        tryCommit();
    }

    private void onBatchNack(long gen, KeyGroup group, OutboxRecord record, Throwable error,
            CompletableFuture<Void> done) {
        awaitingAck--;
        done.complete(null);
        // The batch is aborted: stop sending, and ignore the outcomes of its other sends.
        phase = BatchPhase.ABORTING;
        batchEpoch++;
        Failure failure = countFailure(record, error);
        // The nacked record is still the head of its group: it keeps its place and waits for its retry.
        // A parked record leaves its group.
        abortOnceRecorded(gen, failure, record, () -> removeParked(group, record));
    }

    private void removeParked(KeyGroup group, OutboxRecord record) {
        held.remove(record.getId());
        if (group != null) {
            group.removeHead(record);
        }
    }

    // --- Batch commit and abort ---

    private void tryCommit() {
        if (!batched || batch.isEmpty() || awaitingAck > 0 || phase != BatchPhase.FILLING || recoveryPending) {
            return;
        }
        phase = BatchPhase.COMMITTING;
        List<OutboxRecord> committed = new ArrayList<>(batch);
        long gen = generation;
        delivery.commit(committed).emitOn(context).subscribe().with(
                v -> {
                    if (gen != generation) {
                        return;
                    }
                    deleteBatch(gen, committed);
                },
                commitError -> {
                    if (gen != generation) {
                        return;
                    }
                    phase = BatchPhase.FILLING;
                    batchEpoch++;
                    OutboxRecord failed = failedRecordOf(commitError, committed);
                    if (failed != null) {
                        // Not committed: one record's send failed, after the delivery had acked it.
                        Throwable cause = commitError.getCause() != null ? commitError.getCause() : commitError;
                        sendFailedInBatch(gen, failed, cause);
                        return;
                    }
                    log.warnf(commitError, "Outbox commit failed on channel '%s'. Its outcome is unknown: the"
                            + " delivery is opened again to learn which records the destination has.", channel);
                    reopenAfterFailedCommit(gen);
                });
    }

    /** The record a {@link OutboxDelivery.SendFailedException} names, if it is one of the committed batch. */
    private static OutboxRecord failedRecordOf(Throwable commitError, List<OutboxRecord> committed) {
        if (!(commitError instanceof OutboxDelivery.SendFailedException sendFailed)) {
            return null;
        }
        for (OutboxRecord record : committed) {
            if (record.getId().equals(sendFailed.getRecord().getId())) {
                return record;
            }
        }
        return null;
    }

    /**
     * A record of the batch failed to send, as a nack would have reported: it counts an attempt, or is parked, and
     * the batch is aborted and sent again. The record waits for its retry in its place.
     */
    private void sendFailedInBatch(long gen, OutboxRecord record, Throwable error) {
        phase = BatchPhase.ABORTING;
        Failure failure = countFailure(record, error);
        // The record was tentatively acked, so it is in the batch, not in its group: a parked one leaves the batch.
        abortOnceRecorded(gen, failure, record, () -> {
            batch.remove(record);
            held.remove(record.getId());
        });
    }

    /** Once the failure is recorded, removes the record if it was parked, then aborts the batch. */
    private void abortOnceRecorded(long gen, Failure failure, OutboxRecord record, Runnable removeParked) {
        Runnable abort = () -> {
            if (gen != generation) {
                return;
            }
            if (failure.parked()) {
                removeParked.run();
            }
            abortAndRewind();
        };
        failure.recorded().emitOn(context).subscribe().with(
                v -> abort.run(),
                e -> {
                    log.warnf(e, "Outbox could not record outcome for record %s on channel '%s'", record.getId(),
                            channel);
                    abort.run();
                });
    }

    /**
     * A failed attempt, recorded with the source: the record is parked once it has reached {@code max-attempts}, and
     * retried at {@code nextAttempt} otherwise.
     */
    private record Failure(boolean parked, Instant nextAttempt, Uni<Void> recorded) {
    }

    /** Counts a failed attempt of the record, and records it with the source as a retry or as parked. */
    private Failure countFailure(OutboxRecord record, Throwable error) {
        record.setAttempts(record.getAttempts() + 1);
        if (config.maxAttempts() > 0 && record.getAttempts() >= config.maxAttempts()) {
            log.warnf(error, "Outbox parked record %s on channel '%s' after %d attempts. It will not be sent again"
                    + " unless its status is set back to pending.", record.getId(), channel, record.getAttempts());
            return new Failure(true, null, source.parked(record, error));
        }
        Instant nextAttempt = computeNextAttempt(record.getAttempts());
        logNack(record, error, nextAttempt);
        record.setNextAttemptAt(nextAttempt);
        return new Failure(false, nextAttempt, source.failed(record, nextAttempt, error));
    }

    private void deleteBatch(long gen, List<OutboxRecord> committed) {
        source.delivered(committed).emitOn(context).subscribe().with(
                v -> {
                    if (gen == generation) {
                        batchCommitted(committed);
                    }
                },
                e -> {
                    if (gen == generation) {
                        log.warnf(e, "Outbox could not delete committed batch on channel '%s', retrying", channel);
                        retryDeleteBatch(gen, committed);
                    }
                });
    }

    private void retryDeleteBatch(long gen, List<OutboxRecord> committed) {
        timer.after(config.backoffInitial().toMillis(), () -> {
            if (gen == generation) {
                deleteBatch(gen, committed);
            }
        });
    }

    private void batchCommitted(List<OutboxRecord> committed) {
        batch.clear();
        phase = BatchPhase.FILLING;
        for (OutboxRecord record : committed) {
            held.remove(record.getId());
        }
        groups.values().removeIf(KeyGroup::isEmpty);
        runWhenIdle();
        source.capacityAvailable();
        new ArrayList<>(groups.values()).forEach(KeyGroup::start);
    }

    private void abortAndRewind() {
        long gen = generation;
        delivery.abort().emitOn(context).subscribe().with(
                v -> {
                    if (gen == generation) {
                        rewindBatch();
                    }
                },
                e -> {
                    if (gen == generation) {
                        rewindBatch();
                    }
                });
    }

    /**
     * A commit failed and may or may not have gone through. The batch goes back into its groups, and after a
     * backoff the delivery is opened again: the records it reports are settled, the others are sent again.
     */
    private void reopenAfterFailedCommit(long gen) {
        rewindIntoGroups();
        gate = Gate.CLOSED;
        timer.after(config.backoffInitial().toMillis(), () -> {
            if (gen == generation && gate == Gate.CLOSED) {
                openGate();
            }
        });
    }

    /**
     * Puts the records of the aborted batch back at the front of their groups, then starts every group again from
     * its head, including a group whose head was still in flight in the aborted batch.
     */
    private void rewindBatch() {
        rewindIntoGroups();
        new ArrayList<>(groups.values()).forEach(KeyGroup::start);
    }

    /** Puts the records of the open batch back at the front of their groups, which are left paused. */
    private void rewindIntoGroups() {
        List<OutboxRecord> toRewind = new ArrayList<>(batch);
        batch.clear();
        phase = BatchPhase.FILLING;
        groups.values().forEach(KeyGroup::pause);
        Map<String, List<OutboxRecord>> byGroup = new LinkedHashMap<>();
        for (OutboxRecord r : toRewind) {
            byGroup.computeIfAbsent(batchGroupOf(r), k -> new ArrayList<>()).add(r);
        }
        for (Map.Entry<String, List<OutboxRecord>> entry : byGroup.entrySet()) {
            KeyGroup group = groups.computeIfAbsent(entry.getKey(),
                    name -> new KeyGroup(name, clock, this::runAt, this));
            group.rewind(entry.getValue());
        }
        groups.values().removeIf(KeyGroup::isEmpty);
    }

    // --- Non-batch outcomes ---

    /**
     * A nack is logged as a warning on the first attempt and then every {@value #WARN_EVERY_ATTEMPTS} attempts, so a
     * record that keeps failing stays visible without a line per retry. The other attempts are logged at debug level.
     */
    private void logNack(OutboxRecord record, Throwable error, Instant nextAttempt) {
        int attempts = record.getAttempts();
        if (attempts == 1) {
            log.warnf(error, "Outbox record %s on channel '%s' was nacked, retrying at %s.%s",
                    record.getId(), channel, nextAttempt, blocking(record));
        } else if (attempts % WARN_EVERY_ATTEMPTS == 0) {
            log.warnf("Outbox record %s on channel '%s' was nacked %d times, retrying at %s.%s Last error: %s",
                    record.getId(), channel, attempts, nextAttempt, blocking(record), error);
        } else {
            log.debugf(error, "Outbox record %s on channel '%s' was nacked (attempt %d), retrying at %s",
                    record.getId(), channel, attempts, nextAttempt);
        }
    }

    /** What waits behind a failing record, as a sentence to append to a log message. */
    private String blocking(OutboxRecord record) {
        if (policy == OrderingPolicy.STRICT) {
            return " The records behind it on the channel wait.";
        }
        if (policy == OrderingPolicy.KEY && record.getMsgKey() != null) {
            return " The records with key '" + record.getMsgKey() + "' wait.";
        }
        return "";
    }

    /**
     * Runs {@code next} once the source has recorded an outcome, then completes the ack or nack.
     * A failure to record it is logged and does not stop the flow.
     */
    private void thenOnContext(long gen, Uni<Void> recorded, CompletableFuture<Void> done, String what,
            OutboxRecord record, Runnable next) {
        // The source's Uni may complete on any thread.
        recorded.emitOn(context).subscribe().with(
                v -> {
                    if (gen == generation) {
                        awaitingAck--;
                        next.run();
                    }
                    done.complete(null);
                },
                failure -> {
                    if (gen == generation) {
                        log.warnf(failure, "Outbox could not %s record %s on channel '%s'", what, record.getId(), channel);
                        awaitingAck--;
                        next.run();
                    }
                    done.complete(null);
                });
    }

    /** The record is finished: delivered or parked. */
    private void finished(KeyGroup group, OutboxRecord record) {
        held.remove(record.getId());
        if (group != null) {
            group.headSettled();
            if (group.isEmpty()) {
                groups.remove(group.name());
            }
        }
        runWhenIdle();
        source.capacityAvailable();
    }

    private void retryLater(KeyGroup group, OutboxRecord record, Instant nextAttempt) {
        record.setNextAttemptAt(nextAttempt);
        if (group == null) {
            // Unordered: give the record back, so that any relay picks it up when its retry is due.
            held.remove(record.getId());
            source.released(List.of(record));
            runWhenIdle();
            source.capacityAvailable();
            return;
        }
        if (policy.releaseGroupTailOnRetry()) {
            // Free the room the waiting group takes, so other groups keep flowing.
            List<OutboxRecord> tail = group.removeTail();
            tail.forEach(r -> held.remove(r.getId()));
            source.released(tail);
        }
        runWhenIdle();
        group.headRetrying();
    }

    private void runWhenIdle() {
        if (awaitingAck == 0 && phase != BatchPhase.COMMITTING && whenIdle != null) {
            Runnable action = whenIdle;
            whenIdle = null;
            action.run();
        }
    }

    // --- Mapping ---

    /** Maps a record to a message. A record that cannot be mapped is parked, and {@code null} is returned. */
    private Message<?> toMessage(OutboxRecord record) {
        try {
            Message<?> message = mapper.toMessage(record, resolveType(record));
            return addOutboxMetadata(message, record);
        } catch (Exception e) {
            log.warnf(e, "Outbox mapper failed for record %s, parking", record.getId());
            source.parked(record, e).subscribe().with(v -> {
            }, failure -> log.errorf(failure, "Failed to park record %s", record.getId()));
            return null;
        }
    }

    private Type resolveType(OutboxRecord record) {
        String typeName = record.getPayloadType();
        if (typeName == null) {
            return null;
        }
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        if (loader == null) {
            loader = Dispatcher.class.getClassLoader();
        }
        try {
            return Class.forName(typeName, false, loader);
        } catch (ClassNotFoundException e) {
            // Sending raw bytes in place of the object would silently change the wire format.
            throw new IllegalStateException(
                    "Payload type " + typeName + " of outbox record " + record.getId() + " cannot be loaded", e);
        }
    }

    @SuppressWarnings({ "rawtypes" })
    private Message<?> addOutboxMetadata(Message<?> message, OutboxRecord record) {
        message = ((Message) message)
                .addMetadata(OutboxMetadata.of(record.getId(), record.getMsgKey(), record.getAttempts()));
        for (OutboxMetadataConverter converter : metadataConverters) {
            Metadata restored = converter.restore(record);
            for (Object m : restored) {
                message = ((Message) message).addMetadata(m);
            }
        }
        return message;
    }

    /** Exponential backoff with up to 20% jitter, capped at {@code backoff.max}. */
    public Instant computeNextAttempt(int attempts) {
        long initialMs = config.backoffInitial().toMillis();
        long maxMs = config.backoffMax().toMillis();
        long delayMs = (long) Math.min(maxMs, initialMs * Math.pow(2, attempts - 1));
        long jitter = (long) (delayMs * 0.2 * ThreadLocalRandom.current().nextDouble());
        return clock.instant().plus(Duration.ofMillis(delayMs + jitter));
    }
}
