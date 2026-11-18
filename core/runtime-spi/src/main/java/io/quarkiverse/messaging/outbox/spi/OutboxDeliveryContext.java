package io.quarkiverse.messaging.outbox.spi;

import java.util.concurrent.Executor;
import java.util.function.Consumer;

import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.reactive.messaging.Message;

/**
 * What an {@link OutboxDelivery} gets to work with.
 * <p>
 * <b>Experimental.</b> This SPI may change in a future release.
 */
public class OutboxDeliveryContext {

    private final String channel;
    private final Config channelConfig;
    private final OutboxStore store;
    private final Executor executor;
    private final Consumer<Message<?>> channelSubscriber;
    private final Runnable lostAccess;

    public OutboxDeliveryContext(String channel, Config channelConfig, OutboxStore store,
            Executor executor, Consumer<Message<?>> channelSubscriber, Runnable lostAccess) {
        this.channel = channel;
        this.channelConfig = channelConfig;
        this.store = store;
        this.executor = executor;
        this.channelSubscriber = channelSubscriber;
        this.lostAccess = lostAccess;
    }

    public String getChannel() {
        return channel;
    }

    /** The outgoing channel's configuration, or {@code null} when the channel has none. */
    public Config getChannelConfig() {
        return channelConfig;
    }

    /** The channel's store, for deliveries that keep their progress in the outbox table. */
    public OutboxStore getStore() {
        return store;
    }

    /** Runs an action on the relay's context. */
    public Executor getExecutor() {
        return executor;
    }

    /**
     * Forwards a message to the channel's current subscriber, as the channel emitter does today.
     * Used by the default {@code channel} delivery.
     */
    public Consumer<Message<?>> getChannelSubscriber() {
        return channelSubscriber;
    }

    /**
     * Signals that this delivery has lost exclusive access to the broker, for example because a
     * Kafka producer was fenced. The relay then closes the delivery, gives the records it holds back to the
     * source and starts the source again, which claims from the oldest record. The channel is not reported down.
     * <p>
     * Can be run from any thread: the relay handles it on its own context. Running it more than once is harmless.
     */
    public Runnable getLostAccess() {
        return lostAccess;
    }
}
