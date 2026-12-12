package io.quarkiverse.messaging.outbox.runtime;

import java.util.concurrent.Flow;

import jakarta.enterprise.context.ApplicationScoped;

import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.spi.Connector;

import io.smallrye.reactive.messaging.connector.OutboundConnector;

/**
 * The connector of an outbox channel whose relay is disabled: the records are written, and something else relays
 * them, such as a change data capture pipeline or the relay of a write-only store. SmallRye Reactive Messaging needs a
 * connector on every configured outgoing channel; this one never receives a message.
 * <p>
 * Registered only when a channel sets {@code connector=outbox-write-only}: one more connector on the class path would
 * stop Quarkus from attaching the application's only connector to channels that don't name one.
 */
@ApplicationScoped
@Connector(WriteOnlyConnector.NAME)
public class WriteOnlyConnector implements OutboundConnector {

    public static final String NAME = "outbox-write-only";

    @Override
    public Flow.Subscriber<? extends Message<?>> getSubscriber(Config config) {
        String channel = config.getOptionalValue("channel-name", String.class).orElse("?");
        return new Flow.Subscriber<Message<?>>() {
            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                // Requests nothing: the emitter of a channel without a relay publishes nothing.
            }

            @Override
            public void onNext(Message<?> message) {
                throw new IllegalStateException("Channel '" + channel + "' uses the " + NAME
                        + " connector, which sends nothing, but a message reached it. Is outbox.relay.enabled true?");
            }

            @Override
            public void onError(Throwable throwable) {
            }

            @Override
            public void onComplete() {
            }
        };
    }
}
