package io.quarkiverse.messaging.outbox.runtime;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.jboss.logging.Logger;

import io.quarkiverse.messaging.outbox.runtime.relay.ChannelDelivery;
import io.quarkiverse.messaging.outbox.runtime.relay.Dispatcher;
import io.quarkiverse.messaging.outbox.runtime.relay.OrderingPolicy;
import io.quarkiverse.messaging.outbox.runtime.relay.PollingRecordSource;
import io.quarkiverse.messaging.outbox.spi.OutboxDelivery;
import io.quarkiverse.messaging.outbox.spi.OutboxDeliveryContext;
import io.quarkiverse.messaging.outbox.spi.OutboxMetadataConverter;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordMapper;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordSource;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordSourceContext;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle;
import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.subscription.Cancellable;
import io.vertx.core.Context;
import io.vertx.core.Vertx;

/**
 * Moves committed outbox records to the channel's connector. It is the publisher of the outgoing channel.
 * <p>
 * The work is split in three:
 * <ul>
 * <li>an {@link OutboxRecordSource} gets committed records. The default {@link PollingRecordSource} claims them
 * from the outbox table, and holds the channel lease when the channel is ordered;</li>
 * <li>a {@link Dispatcher} sends them downstream and reports each ack or nack back to the source;</li>
 * <li>an {@link OutboxDelivery} does the actual send. The default {@link ChannelDelivery} forwards to the
 * channel's connector through its emitter; a custom delivery can send directly to a broker.</li>
 * </ul>
 * What differs between strict, key and no ordering is in {@link OrderingPolicy}.
 * <p>
 * All relay state is touched from one Vert.x context only. This class owns that context and the lifecycle:
 * subscribe, lease loss, cancel and shutdown.
 */
public class OutboxRelay implements Executor {

    private static final Logger log = Logger.getLogger(OutboxRelay.class);

    private final Context context;
    private final Vertx vertx;
    private final String channel;
    private final OutboxConfig config;
    private final Config channelConfig;
    private final OutboxStore store;
    private final OutboxRecordSource source;
    private final Dispatcher dispatcher;
    private final OutboxDelivery.Factory deliveryFactory;
    private final OutboxRecordSource.Listener listener = new OutboxRecordSource.Listener() {
        @Override
        public void lostAccess() {
            onLostAccess();
        }

        @Override
        public void failed(Throwable failure) {
            onSourceFailed(failure);
        }
    };

    // --- On the relay's context ---
    /** Subscribed and not cancelled or shut down. */
    private boolean running;
    private int restarts;
    private Cancellable restartTimer;
    /** Why the source stopped, until it is started again. Read by the health check. */
    private volatile Throwable sourceFailure;
    /** The source was stopped because the delivery lost its access, and starts again soon. */
    private boolean deliveryRestartPending;
    /**
     * The delivery, created in {@link #getPublisher()}. Closed on shutdown and on lost access, after which the
     * dispatcher may open it again: it is never replaced.
     */
    private OutboxDelivery delivery;

    /** A relay that polls the outbox table, with the default channel delivery. */
    public OutboxRelay(OutboxStore store, OutboxRecordMapper mapper, List<OutboxMetadataConverter> metadataConverters,
            OutboxConfig config, Clock clock, String channel, Vertx vertx) {
        this(store, mapper, metadataConverters, config, clock, channel, vertx, null, null, null);
    }

    /**
     * @param sourceFactory creates the record source, or {@code null} for the polling source
     * @param channelConfig the channel's configuration, passed to the source and delivery factories; may be {@code null}
     * @param deliveryFactory creates the delivery, or {@code null} for the default channel delivery
     */
    public OutboxRelay(OutboxStore store, OutboxRecordMapper mapper, List<OutboxMetadataConverter> metadataConverters,
            OutboxConfig config, Clock clock, String channel, Vertx vertx, OutboxRecordSource.Factory sourceFactory,
            Config channelConfig, OutboxDelivery.Factory deliveryFactory) {
        this.context = VertxContext.createNewDuplicatedContext(vertx.getOrCreateContext());
        VertxContextSafetyToggle.setContextSafe(this.context, true);
        this.vertx = vertx;
        this.channel = channel;
        this.config = config;
        this.channelConfig = channelConfig;
        this.store = store;
        this.deliveryFactory = deliveryFactory;

        OrderingPolicy policy = OrderingPolicy.of(config.ordering());
        this.source = sourceFactory == null
                ? new PollingRecordSource(store, config, policy, clock, channel, vertx, this)
                : sourceFactory.create(new OutboxRecordSourceContext(channel, channelConfig, store, clock, this,
                        scheduler()));
        this.dispatcher = new Dispatcher(policy, config, mapper, metadataConverters, clock, channel, this,
                (delayMs, action) -> vertx.setTimer(delayMs, id -> execute(action)), source);
    }

    /** Backward-compatible constructor without delivery factory. */
    public OutboxRelay(OutboxStore store, OutboxRecordMapper mapper, List<OutboxMetadataConverter> metadataConverters,
            OutboxConfig config, Clock clock, String channel, Vertx vertx, OutboxRecordSource.Factory sourceFactory,
            Config channelConfig) {
        this(store, mapper, metadataConverters, config, clock, channel, vertx, sourceFactory, channelConfig, null);
    }

    /** Runs the action on the relay's context. */
    @Override
    public void execute(Runnable action) {
        context.runOnContext(v -> action.run());
    }

    /** Vert.x timers whose actions run on the relay's context. */
    private OutboxRecordSourceContext.Scheduler scheduler() {
        return new OutboxRecordSourceContext.Scheduler() {
            @Override
            public Cancellable schedule(Duration delay, Runnable action) {
                long id = vertx.setTimer(Math.max(1, delay.toMillis()), t -> execute(action));
                return () -> vertx.cancelTimer(id);
            }

            @Override
            public Cancellable schedulePeriodically(Duration period, Runnable action) {
                long id = vertx.setPeriodic(Math.max(1, period.toMillis()), t -> execute(action));
                return () -> vertx.cancelTimer(id);
            }
        };
    }

    /** Why the record source stopped, while the relay waits to start it again. */
    public Optional<Throwable> getSourceFailure() {
        return Optional.ofNullable(sourceFailure);
    }

    public String getChannel() {
        return channel;
    }

    public Multi<Message<?>> getPublisher() {
        return Multi.createFrom().emitter(emitter -> {
            execute(() -> {
                running = true;
                delivery = createDelivery(emitter::emit);
                java.util.function.Function<java.util.Set<Long>, io.smallrye.mutiny.Uni<Void>> recovery = delivery
                        .batched()
                                ? seqs -> store.delivered(seqs, config.isKeepRetention())
                                : null;
                dispatcher.start(delivery, listener::failed, recovery);
                source.start(dispatcher, listener);
            });
            emitter.onTermination(() -> execute(this::onCancel));
        });
    }

    private OutboxDelivery createDelivery(java.util.function.Consumer<Message<?>> channelSubscriber) {
        if (deliveryFactory == null) {
            return new ChannelDelivery(channelSubscriber);
        }
        // The delivery may report lost access from any thread: the relay's state only changes on its context.
        return deliveryFactory.create(new OutboxDeliveryContext(channel, channelConfig, store, this,
                channelSubscriber, () -> execute(this::onDeliveryLostAccess)));
    }

    /** A transaction that wrote a record has committed: look for it now instead of waiting for the poll timer. */
    public void signal() {
        execute(source::signal);
    }

    /**
     * Stops claiming, waits for the messages already sent to be acked or nacked, then closes the delivery
     * and gives the remaining records and the lease back. The caller bounds the wait.
     */
    public CompletableFuture<Void> shutdown() {
        CompletableFuture<Void> done = new CompletableFuture<>();
        execute(() -> {
            stopRunning();
            source.stop();
            dispatcher.stop();
            dispatcher.whenIdle(() -> closeDeliveryThen(() -> giveBack(done)));
        });
        return done;
    }

    public Instant computeNextAttempt(int attempts) {
        return dispatcher.computeNextAttempt(attempts);
    }

    // --- On the relay's context ---

    /** The source can no longer read the channel: forget everything held here. It now belongs to someone else. */
    private void onLostAccess() {
        closeDeliveryBestEffort();
        dispatcher.dropAll();
    }

    /**
     * The delivery lost its exclusive access (e.g. a Kafka producer was fenced). The source may still hold the
     * lease, so the records it handed out are given back and the source starts again: the restart acquires the
     * lease, which clears the claims, and claims from the oldest record. Only forgetting the records would leave
     * their claims until they expire, while later records, which nobody claimed, went first.
     * <p>
     * This is not a failure: the channel is not reported down. If another relay took the channel over, the
     * restarted source does not get the lease and waits.
     */
    private void onDeliveryLostAccess() {
        if (!running || sourceFailure != null || deliveryRestartPending) {
            return;
        }
        deliveryRestartPending = true;
        long delayMs = config.backoffInitial().toMillis();
        log.warnf("Outbox delivery of channel '%s' lost its exclusive access, restarting the record source in %d ms",
                channel, delayMs);
        source.stop();
        closeDeliveryBestEffort();
        source.close(dispatcher.dropAll())
                .emitOn(this)
                .subscribe().with(v -> scheduleRestart(delayMs), e -> scheduleRestart(delayMs));
    }

    private void onCancel() {
        stopRunning();
        source.stop();
        dispatcher.stop();
        closeDeliveryThen(() -> giveBack(new CompletableFuture<>()));
    }

    private void stopRunning() {
        running = false;
        if (restartTimer != null) {
            restartTimer.cancel();
            restartTimer = null;
        }
    }

    /**
     * The source cannot go on: drop what it handed out, close the delivery and the source, and start them
     * again after a growing delay. The channel is reported down meanwhile.
     */
    private void onSourceFailed(Throwable failure) {
        if (!running || sourceFailure != null || deliveryRestartPending) {
            return; // a restart is already on its way
        }
        sourceFailure = failure;
        long delayMs = Math.min(config.backoffMax().toMillis(),
                config.backoffInitial().toMillis() * (1L << Math.min(restarts, 20)));
        restarts++;
        log.errorf(failure, "Outbox record source of channel '%s' failed, restarting it in %d ms", channel, delayMs);
        source.stop();
        closeDeliveryBestEffort();
        source.close(dispatcher.dropAll())
                .emitOn(this)
                .subscribe().with(v -> scheduleRestart(delayMs), e -> scheduleRestart(delayMs));
    }

    private void scheduleRestart(long delayMs) {
        if (!running) {
            return;
        }
        long id = vertx.setTimer(Math.max(1, delayMs), t -> execute(this::restartSource));
        restartTimer = () -> vertx.cancelTimer(id);
    }

    private void restartSource() {
        restartTimer = null;
        if (!running) {
            return;
        }
        log.infof("Outbox restarting the record source of channel '%s'", channel);
        sourceFailure = null;
        deliveryRestartPending = false;
        source.start(dispatcher, listener);
    }

    private void giveBack(CompletableFuture<Void> done) {
        source.close(dispatcher.dropAll())
                .emitOn(this)
                .subscribe().with(v -> done.complete(null), e -> done.complete(null));
    }

    /**
     * Closes the delivery without waiting for it. Used on lost access and source failure. The reference is kept: the
     * dispatcher opens the same delivery again after the restart, and the next close must reach it.
     */
    private void closeDeliveryBestEffort() {
        OutboxDelivery current = delivery;
        if (current != null) {
            current.close().subscribe().with(
                    v -> {
                    },
                    e -> log.warnf(e, "Delivery close failed on channel '%s'", channel));
        }
    }

    /** Closes the delivery and runs the action when done. The reference is kept, as above. */
    private void closeDeliveryThen(Runnable action) {
        OutboxDelivery current = delivery;
        if (current != null) {
            current.close().emitOn(this).subscribe().with(
                    v -> action.run(),
                    e -> action.run());
        } else {
            action.run();
        }
    }
}
