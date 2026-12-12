package io.quarkiverse.messaging.outbox.runtime.relay;

import java.util.function.Consumer;

import org.eclipse.microprofile.reactive.messaging.Message;

import io.quarkiverse.messaging.outbox.spi.OutboxDelivery;
import io.quarkiverse.messaging.outbox.spi.OutboxDeliveryContext;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;

/**
 * The default delivery: forwards messages to the channel's connector through its subscriber, exactly as
 * the relay did before the delivery SPI was introduced.
 */
public final class ChannelDelivery implements OutboxDelivery {

    private final Consumer<Message<?>> subscriber;

    public ChannelDelivery(Consumer<Message<?>> subscriber) {
        this.subscriber = subscriber;
    }

    @Override
    public void send(OutboxRecord record, Message<?> message) {
        subscriber.accept(message);
    }

    /** Creates a {@link ChannelDelivery} from the context's channel subscriber. */
    public static class Factory implements OutboxDelivery.Factory {

        @Override
        public OutboxDelivery create(OutboxDeliveryContext context) {
            return new ChannelDelivery(context.getChannelSubscriber());
        }
    }
}
