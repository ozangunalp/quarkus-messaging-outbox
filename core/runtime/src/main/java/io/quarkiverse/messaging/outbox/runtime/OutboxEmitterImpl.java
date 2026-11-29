package io.quarkiverse.messaging.outbox.runtime;

import java.lang.reflect.Type;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow.Publisher;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;
import org.jboss.logging.Logger;

import io.quarkiverse.messaging.outbox.OptimisticRollbackHandler;
import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkiverse.messaging.outbox.OutboxMetadata;
import io.quarkiverse.messaging.outbox.spi.OutboxMetadataConverter;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordMapper;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.smallrye.mutiny.subscription.MultiEmitter;
import io.smallrye.reactive.messaging.MessagePublisherProvider;
import io.smallrye.reactive.messaging.keyed.KeyValueExtractor;
import io.vertx.core.Context;
import io.vertx.core.Vertx;

/**
 * The {@link OutboxEmitter} of a channel.
 * <p>
 * In transactional mode, {@code send()} writes the record in the caller's transaction and the relay sends it.
 * <p>
 * In optimistic mode, {@code send()} sends the message to the broker at once, and the record is written only if
 * the message may not have reached the broker:
 * <ul>
 * <li>In a JTA transaction, the decision is taken just before the commit ({@link OptimisticCommit}). The commit waits
 * up to {@code outbox.optimistic.ack-wait} for the outcome of the send. An ack writes nothing, a nack writes the
 * record for the relay, no outcome writes the record held ({@link OptimisticHolds}), and the hold ends when the
 * outcome arrives. If the transaction rolls back after the broker acked, the {@link OptimisticRollbackHandler} is
 * called.</li>
 * <li>Otherwise (Hibernate Reactive, or no transaction), {@code send()} waits up to {@code ack-wait} for the outcome
 * and decides the same way, writing the record through {@link OutboxStore#persist}.</li>
 * </ul>
 */
public class OutboxEmitterImpl<T> implements OutboxEmitter<T>, MessagePublisherProvider<Object> {

    private static final Logger log = Logger.getLogger(OutboxEmitterImpl.class);

    private final String channel;
    private final OutboxStore store;
    private final OutboxRecordMapper mapper;
    private final OutboxRelay relay;
    private final List<OutboxMetadataConverter> metadataConverters;
    private final KeyValueExtractor keyExtractor;
    private final boolean optimistic;
    private final Duration ackWait;
    private final Duration maxHold;
    private final OptimisticRollbackHandler rollbackHandler;
    private final OptimisticHolds holds;

    // Optimistic direct path
    private Multi<Message<?>> directPublisher;
    private volatile MultiEmitter<? super Message<?>> internalEmitter;

    public OutboxEmitterImpl(String channel, OutboxStore store, OutboxRecordMapper mapper, OutboxRelay relay,
            List<OutboxMetadataConverter> metadataConverters, KeyValueExtractor keyExtractor, OutboxConfig config) {
        this(channel, store, mapper, relay, metadataConverters, keyExtractor, config, null);
    }

    /**
     * @param rollbackHandler called in optimistic mode when the broker acked a message whose transaction rolled
     *        back; {@code null} logs a warning
     */
    public OutboxEmitterImpl(String channel, OutboxStore store, OutboxRecordMapper mapper, OutboxRelay relay,
            List<OutboxMetadataConverter> metadataConverters, KeyValueExtractor keyExtractor, OutboxConfig config,
            OptimisticRollbackHandler rollbackHandler) {
        this.channel = channel;
        this.store = store;
        this.mapper = mapper;
        this.relay = relay;
        this.metadataConverters = metadataConverters;
        this.keyExtractor = keyExtractor;
        this.optimistic = config.isOptimistic();
        this.ackWait = config.ackWait();
        this.maxHold = config.maxHold();
        if (optimistic) {
            this.rollbackHandler = rollbackHandler != null ? rollbackHandler : new LoggingRollbackHandler();
            this.holds = new OptimisticHolds(store, channel, config.leaseDuration(), config.isKeepRetention(),
                    this::signalRelay, Clock.systemUTC(), Infrastructure.getDefaultWorkerPool());
            this.directPublisher = Multi.createFrom().emitter(emitter -> this.internalEmitter = emitter);
        } else {
            this.rollbackHandler = null;
            this.holds = null;
        }
    }

    @Override
    public Uni<Void> send(T payload) {
        return sendMessage(Message.of(payload));
    }

    @Override
    public Uni<Void> send(String key, T payload) {
        Message<T> message = Message.of(payload, Metadata.of(OutboxMetadata.withKey(key)));
        return sendMessage(message);
    }

    @Override
    public <M extends Message<? extends T>> Uni<Void> sendMessage(M message) {
        if (optimistic) {
            return sendOptimistic(message);
        }
        return sendViaStore(message);
    }

    private <M extends Message<? extends T>> Uni<Void> sendViaStore(M message) {
        Message<? extends T> keyed = enrichWithKey(message);
        Message<? extends T> enriched = unwrapPayload(keyed);
        OutboxRecord record = mapper.toRecord(channel, enriched);
        assignId(record, keyed);
        // Converters see the message as sent, before a wrapper payload such as Record<K, V> is unwrapped.
        extractMetadata(record, keyed);
        log.debugf("Outbox persisting message on channel '%s'", channel);
        return store.persist(record, this::signalRelay).chain(() -> Uni.createFrom().completionStage(enriched.ack()));
    }

    private <M extends Message<? extends T>> Uni<Void> sendOptimistic(M message) {
        Message<? extends T> keyed = enrichWithKey(message);
        Message<? extends T> enriched = unwrapPayload(keyed);
        OutboxRecord record = mapper.toRecord(channel, enriched);
        assignId(record, keyed);
        extractMetadata(record, keyed);

        MultiEmitter<? super Message<?>> direct = internalEmitter;
        if (direct == null) {
            log.debugf("Outbox optimistic: no subscriber on channel '%s', storing to outbox", channel);
            return store.persist(record, this::signalRelay)
                    .chain(() -> Uni.createFrom().completionStage(enriched.ack()));
        }
        Type payloadType = resolveType(record.getPayloadType());
        Message<?> wireMessage = restoreMetadata(mapper.toMessage(record, payloadType), record);

        // Deferred: the store hooks into the transaction of the thread that subscribes, the caller's.
        return Uni.createFrom().deferred(() -> {
            CompletableFuture<Boolean> outcome = new CompletableFuture<>();
            // Hooked before the send: if the transaction cannot take the record, nothing is sent.
            boolean hooked = store.hookCommit(new OptimisticCommit(record, keyed, enriched, outcome));
            direct.emit(withOutcome(wireMessage, outcome));
            if (hooked) {
                return Uni.createFrom().voidItem();
            }
            return awaitOutcome(outcome)
                    .chain(acked -> storeUnlessAcked(record, acked, outcome))
                    .chain(() -> Uni.createFrom().completionStage(enriched.ack()));
        });
    }

    /** The message as sent to the broker: its ack or nack completes {@code outcome}. */
    @SuppressWarnings("unchecked")
    private Message<?> withOutcome(Message<?> wireMessage, CompletableFuture<Boolean> outcome) {
        return ((Message<Object>) wireMessage)
                .withAck(() -> {
                    outcome.complete(true);
                    return CompletableFuture.completedFuture(null);
                })
                .withNack(t -> {
                    log.debugf(t, "Outbox optimistic: direct send nacked on channel '%s'", channel);
                    outcome.complete(false);
                    return CompletableFuture.completedFuture(null);
                });
    }

    /**
     * Waits up to {@code ack-wait} for the outcome: {@code true} for an ack, {@code false} for a nack, {@code null}
     * for none yet. Emits on the caller's Vert.x context, if any: a Hibernate Reactive transaction lives there.
     */
    private Uni<Boolean> awaitOutcome(CompletableFuture<Boolean> outcome) {
        if (ackWait.isZero() || outcome.isDone()) {
            return Uni.createFrom().item(outcome.getNow(null));
        }
        Context context = Vertx.currentContext();
        Uni<Boolean> result = Uni.createFrom().completionStage(outcome.copy())
                .ifNoItem().after(ackWait).recoverWithItem(() -> null);
        return context == null ? result : result.emitOn(cmd -> context.runOnContext(v -> cmd.run()));
    }

    /** The same as {@link #awaitOutcome}, blocking: for the commit, on the transaction's thread. */
    private Boolean awaitOutcomeBlocking(CompletableFuture<Boolean> outcome) {
        if (ackWait.isZero()) {
            return outcome.getNow(null);
        }
        try {
            return outcome.get(ackWait.toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException | ExecutionException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return outcome.getNow(null);
        }
    }

    /** Without a commit hook: writes nothing after an ack, the record after a nack, and the record held otherwise. */
    private Uni<Void> storeUnlessAcked(OutboxRecord record, Boolean acked, CompletableFuture<Boolean> outcome) {
        if (Boolean.TRUE.equals(acked)) {
            return Uni.createFrom().voidItem();
        }
        if (Boolean.FALSE.equals(acked)) {
            log.debugf("Outbox optimistic: storing nacked message %s on channel '%s'", record.getId(), channel);
            return store.persist(record, this::signalRelay);
        }
        log.debugf("Outbox optimistic: no outcome for message %s on channel '%s' after %s, storing it held",
                record.getId(), channel, ackWait);
        holds.markHeld(record);
        // The write may join the caller's transaction, which may still roll back: ending the hold then finds no record.
        return store.persist(record, () -> {
        }).invoke(() -> holds.track(record, bounded(outcome)));
    }

    /** The outcome, failing once {@code max-hold} has passed without one. */
    private CompletableFuture<Boolean> bounded(CompletableFuture<Boolean> outcome) {
        return outcome.copy().orTimeout(maxHold.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void signalRelay() {
        if (relay != null) {
            relay.signal();
        }
    }

    private void onRollback(OutboxRecord record, Message<?> message) {
        try {
            rollbackHandler.onRollback(record, message);
        } catch (RuntimeException e) {
            log.errorf(e, "Outbox optimistic: the rollback handler failed for message %s on channel '%s'",
                    record.getId(), channel);
        }
    }

    /**
     * The decision of one optimistic send in a JTA transaction, taken just before the commit. The send's outcome
     * may arrive at any time, from any thread: before the commit, while the commit waits, or after it.
     */
    private final class OptimisticCommit implements OutboxStore.CommitHook {

        private final OutboxRecord record;
        private final Message<?> sent;
        private final Message<?> enriched;
        private final CompletableFuture<Boolean> outcome;
        private volatile boolean written;
        private volatile boolean held;

        OptimisticCommit(OutboxRecord record, Message<?> sent, Message<?> enriched,
                CompletableFuture<Boolean> outcome) {
            this.record = record;
            this.sent = sent;
            this.enriched = enriched;
            this.outcome = outcome;
        }

        @Override
        public OutboxRecord beforeCommit() {
            Boolean acked = awaitOutcomeBlocking(outcome);
            if (Boolean.TRUE.equals(acked)) {
                return null;
            }
            written = true;
            if (acked == null) {
                log.debugf("Outbox optimistic: no outcome for message %s on channel '%s' at commit, storing it held",
                        record.getId(), channel);
                holds.markHeld(record);
                held = true;
            } else {
                log.debugf("Outbox optimistic: storing nacked message %s on channel '%s'", record.getId(), channel);
            }
            return record;
        }

        @Override
        public void afterCompletion(boolean committed) {
            if (committed) {
                if (held) {
                    holds.track(record, bounded(outcome));
                } else if (written) {
                    signalRelay();
                }
                enriched.ack();
                return;
            }
            // The record, held or not, is gone with the transaction. A message the broker took is not.
            bounded(outcome).thenAccept(acked -> {
                if (acked) {
                    Infrastructure.getDefaultWorkerPool().execute(() -> onRollback(record, sent));
                }
            });
        }
    }

    /** Stops renewing holds. Pending holds expire, and the relay sends their records. */
    public void close() {
        if (holds != null) {
            holds.close();
        }
    }

    @SuppressWarnings("unchecked")
    private <M extends Message<? extends T>> Message<? extends T> enrichWithKey(M message) {
        if (message.getMetadata(OutboxMetadata.class).flatMap(OutboxMetadata::getKey).isPresent()) {
            return message;
        }
        String key = extractKeyFromConverters(message);
        if (key == null && keyExtractor != null
                && keyExtractor.canExtract(message, String.class, Object.class)) {
            Object extracted = keyExtractor.extractKey(message, String.class);
            if (extracted instanceof String s) {
                key = s;
            } else if (extracted != null) {
                // Outbox keys are strings. Converting silently could produce keys consumers do not expect.
                throw new IllegalArgumentException("Key extractor " + keyExtractor.getClass().getName()
                        + " returned a " + extracted.getClass().getName() + " for channel '" + channel
                        + "', but outbox keys must be strings");
            }
        }
        if (key != null) {
            // Adding OutboxMetadata replaces the one on the message: keep the ID the application may have set.
            UUID id = message.getMetadata(OutboxMetadata.class).flatMap(OutboxMetadata::getId).orElse(null);
            return (Message<? extends T>) ((Message<Object>) message)
                    .addMetadata(OutboxMetadata.withId(id, key));
        }
        return message;
    }

    /**
     * The one place the outbox ID is assigned, before anything reads it: the direct send in optimistic mode, the
     * converters and the store. The application's {@link OutboxMetadata#withId} wins over an ID the mapper set.
     */
    private static void assignId(OutboxRecord record, Message<?> message) {
        Optional<UUID> requested = message.getMetadata(OutboxMetadata.class).flatMap(OutboxMetadata::getId);
        if (requested.isPresent()) {
            record.setId(requested.get());
        } else if (record.getId() == null) {
            record.setId(UUID.randomUUID());
        }
    }

    private void extractMetadata(OutboxRecord record, Message<?> message) {
        for (OutboxMetadataConverter converter : metadataConverters) {
            record.getHeaders().putAll(converter.extract(message));
        }
    }

    @SuppressWarnings({ "rawtypes" })
    private Message<?> restoreMetadata(Message<?> msg, OutboxRecord record) {
        for (OutboxMetadataConverter converter : metadataConverters) {
            Metadata restored = converter.restore(record);
            for (Object m : restored) {
                msg = ((Message) msg).addMetadata(m);
            }
        }
        return msg;
    }

    @SuppressWarnings("unchecked")
    private <M extends Message<? extends T>> Message<? extends T> unwrapPayload(M message) {
        for (OutboxMetadataConverter converter : metadataConverters) {
            var value = converter.extractValue(message);
            if (value.isPresent()) {
                return (Message<? extends T>) Message.of(value.get(), message.getMetadata());
            }
        }
        return message;
    }

    private String extractKeyFromConverters(Message<?> message) {
        for (OutboxMetadataConverter converter : metadataConverters) {
            var key = converter.extractKey(message);
            if (key.isPresent()) {
                return key.get();
            }
        }
        return null;
    }

    @Override
    public void sendAndAwait(T payload) {
        send(payload).await().indefinitely();
    }

    @Override
    public void sendAndAwait(String key, T payload) {
        send(key, payload).await().indefinitely();
    }

    @Override
    public <M extends Message<? extends T>> void sendMessageAndAwait(M message) {
        sendMessage(message).await().indefinitely();
    }

    @Override
    public Publisher<Message<? extends Object>> getPublisher() {
        if (optimistic && relay != null) {
            return Multi.createBy().merging().streams(directPublisher, relay.getPublisher());
        }
        if (optimistic) {
            return directPublisher;
        }
        if (relay != null) {
            return relay.getPublisher();
        }
        return Multi.createFrom().nothing();
    }

    public String getChannel() {
        return channel;
    }

    private static Type resolveType(String typeName) {
        if (typeName == null) {
            return null;
        }
        try {
            return Class.forName(typeName, false, Thread.currentThread().getContextClassLoader());
        } catch (ClassNotFoundException e) {
            return null;
        }
    }
}
