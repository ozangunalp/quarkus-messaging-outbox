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
import io.quarkiverse.messaging.outbox.spi.HoldingWriter;
import io.quarkiverse.messaging.outbox.spi.OutboxMetadataConverter;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordMapper;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkiverse.messaging.outbox.spi.OutboxWrite;
import io.quarkiverse.messaging.outbox.spi.OutboxWriter;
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
 * and decides the same way, writing the record through {@link OutboxWriter#write}.</li>
 * </ul>
 */
public class OutboxEmitterImpl<T> implements OutboxEmitter<T>, MessagePublisherProvider<Object> {

    private static final Logger log = Logger.getLogger(OutboxEmitterImpl.class);

    private final String channel;
    private final OutboxWriter store;
    /** The store, in optimistic mode. */
    private final HoldingWriter holdingStore;
    /** The store assigns the id: the emitter assigns none, and refuses one set by the application. */
    private final boolean storeAssignsId;
    /**
     * The store is also read by our relay, so the metadata converters store connector metadata in the record's
     * headers. A write-only store's records are relayed by something else, which can't read that format.
     */
    private final boolean convertMetadata;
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

    public OutboxEmitterImpl(String channel, OutboxWriter store, OutboxRecordMapper mapper, OutboxRelay relay,
            List<OutboxMetadataConverter> metadataConverters, KeyValueExtractor keyExtractor, OutboxConfig config) {
        this(channel, store, mapper, relay, metadataConverters, keyExtractor, config, null);
    }

    /**
     * @param rollbackHandler called in optimistic mode when the broker acked a message whose transaction rolled
     *        back; {@code null} logs a warning
     */
    public OutboxEmitterImpl(String channel, OutboxWriter store, OutboxRecordMapper mapper, OutboxRelay relay,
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
        this.storeAssignsId = store.features().contains(OutboxWriter.Feature.ASSIGNS_ID);
        this.convertMetadata = store instanceof OutboxStore;
        if (optimistic) {
            if (!(store instanceof HoldingWriter holding)) {
                throw new IllegalStateException("outbox.mode=optimistic on channel '" + channel + "' needs a store"
                        + " that holds records, but " + store.getClass().getName() + " does not implement "
                        + HoldingWriter.class.getName());
            }
            this.holdingStore = holding;
            this.rollbackHandler = rollbackHandler != null ? rollbackHandler : new LoggingRollbackHandler();
            this.holds = new OptimisticHolds(holding, channel, config.leaseDuration(), config.isKeepRetention(),
                    this::signalRelay, Clock.systemUTC(), Infrastructure.getDefaultWorkerPool());
            this.directPublisher = Multi.createFrom().emitter(emitter -> this.internalEmitter = emitter);
        } else {
            this.holdingStore = null;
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
        if (storeAssignsId) {
            if (requestedId(keyed).isPresent()) {
                return Uni.createFrom().failure(new IllegalArgumentException("The store of channel '" + channel
                        + "' assigns the outbox ID itself, so OutboxMetadata.withId cannot set one"));
            }
            record.setId(null);
        } else {
            assignId(record, keyed);
        }
        // Converters see the message as sent, before a wrapper payload such as Record<K, V> is unwrapped.
        extractMetadata(record, keyed);
        log.debugf("Outbox writing message on channel '%s'", channel);
        return store.write(new OutboxWrite(record, keyed.getMetadata(), this::signalRelay))
                .chain(() -> Uni.createFrom().completionStage(enriched.ack()));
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
            return store.write(new OutboxWrite(record, keyed.getMetadata(), this::signalRelay))
                    .chain(() -> Uni.createFrom().completionStage(enriched.ack()));
        }
        Type payloadType = resolveType(record.getPayloadType());
        Message<?> wireMessage = restoreMetadata(mapper.toMessage(record, payloadType), record);

        // Deferred: the store hooks into the transaction of the thread that subscribes, the caller's.
        return Uni.createFrom().deferred(() -> {
            CompletableFuture<Boolean> outcome = new CompletableFuture<>();
            // Hooked before the send: if the transaction cannot take the record, nothing is sent.
            boolean hooked = holdingStore.hookCommit(new OptimisticCommit(record, keyed, enriched, outcome));
            direct.emit(withOutcome(wireMessage, outcome));
            if (hooked) {
                return Uni.createFrom().voidItem();
            }
            return awaitOutcome(outcome)
                    .chain(result -> storeUnlessAcked(record, keyed, result, outcome))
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

    /** What became of a direct send once {@code ack-wait} is over. */
    private enum SendOutcome {
        /** The broker has the message: nothing is written. */
        ACKED,
        /** The broker refused it: the record is written for the relay. */
        NACKED,
        /** No answer yet: the record is written held, and the hold ends when the answer comes. */
        PENDING;

        /** The outcome of a future completed with {@code true} for an ack and {@code false} for a nack. */
        static SendOutcome of(Boolean acked) {
            return acked == null ? PENDING : acked ? ACKED : NACKED;
        }
    }

    /**
     * Waits up to {@code ack-wait} for the outcome. Emits on the caller's Vert.x context, if any: a Hibernate Reactive
     * transaction lives there.
     */
    private Uni<SendOutcome> awaitOutcome(CompletableFuture<Boolean> outcome) {
        if (ackWait.isZero() || outcome.isDone()) {
            return Uni.createFrom().item(SendOutcome.of(outcome.getNow(null)));
        }
        Context context = Vertx.currentContext();
        Uni<SendOutcome> result = Uni.createFrom().completionStage(outcome.copy()).map(SendOutcome::of)
                .ifNoItem().after(ackWait).recoverWithItem(SendOutcome.PENDING);
        return context == null ? result : result.emitOn(cmd -> context.runOnContext(v -> cmd.run()));
    }

    /** The same as {@link #awaitOutcome}, blocking: for the commit, on the transaction's thread. */
    private SendOutcome awaitOutcomeBlocking(CompletableFuture<Boolean> outcome) {
        if (ackWait.isZero()) {
            return SendOutcome.of(outcome.getNow(null));
        }
        try {
            return SendOutcome.of(outcome.get(ackWait.toNanos(), TimeUnit.NANOSECONDS));
        } catch (TimeoutException | ExecutionException e) {
            return SendOutcome.PENDING;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return SendOutcome.of(outcome.getNow(null));
        }
    }

    /** Without a commit hook: writes the record as {@code result} says. */
    private Uni<Void> storeUnlessAcked(OutboxRecord record, Message<?> sent, SendOutcome result,
            CompletableFuture<Boolean> outcome) {
        return switch (result) {
            case ACKED -> Uni.createFrom().voidItem();
            case NACKED -> {
                log.debugf("Outbox optimistic: storing nacked message %s on channel '%s'", record.getId(), channel);
                yield store.write(new OutboxWrite(record, sent.getMetadata(), this::signalRelay));
            }
            case PENDING -> {
                log.debugf("Outbox optimistic: no outcome for message %s on channel '%s' after %s, storing it held",
                        record.getId(), channel, ackWait);
                holds.markHeld(record);
                // The write may join the caller's transaction, which may still roll back: ending the hold then
                // finds no record.
                yield store.write(new OutboxWrite(record, sent.getMetadata(), null))
                        .invoke(() -> holds.track(record, bounded(outcome)));
            }
        };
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
    private final class OptimisticCommit implements HoldingWriter.CommitHook {

        private final OutboxRecord record;
        private final Message<?> sent;
        private final Message<?> enriched;
        private final CompletableFuture<Boolean> outcome;
        /** What {@link #beforeCommit} decided. */
        private volatile SendOutcome decided = SendOutcome.ACKED;

        OptimisticCommit(OutboxRecord record, Message<?> sent, Message<?> enriched,
                CompletableFuture<Boolean> outcome) {
            this.record = record;
            this.sent = sent;
            this.enriched = enriched;
            this.outcome = outcome;
        }

        @Override
        public OutboxRecord beforeCommit() {
            decided = awaitOutcomeBlocking(outcome);
            return switch (decided) {
                case ACKED -> null;
                case NACKED -> {
                    log.debugf("Outbox optimistic: storing nacked message %s on channel '%s'", record.getId(),
                            channel);
                    yield record;
                }
                case PENDING -> {
                    log.debugf("Outbox optimistic: no outcome for message %s on channel '%s' at commit, storing it"
                            + " held", record.getId(), channel);
                    holds.markHeld(record);
                    yield record;
                }
            };
        }

        @Override
        public void afterCompletion(boolean committed) {
            if (committed) {
                switch (decided) {
                    case ACKED -> {
                    }
                    case NACKED -> signalRelay();
                    case PENDING -> holds.track(record, bounded(outcome));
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
        Optional<UUID> requested = requestedId(message);
        if (requested.isPresent()) {
            record.setId(requested.get());
        } else if (record.getId() == null) {
            record.setId(UUID.randomUUID());
        }
    }

    /** The outbox ID the application set with {@link OutboxMetadata#withId}, if any. */
    private static Optional<UUID> requestedId(Message<?> message) {
        return message.getMetadata(OutboxMetadata.class).flatMap(OutboxMetadata::getId);
    }

    private void extractMetadata(OutboxRecord record, Message<?> message) {
        if (!convertMetadata) {
            return;
        }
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
