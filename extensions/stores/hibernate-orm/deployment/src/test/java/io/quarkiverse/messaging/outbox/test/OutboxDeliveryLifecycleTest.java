package io.quarkiverse.messaging.outbox.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkiverse.messaging.outbox.spi.OutboxDelivery;
import io.quarkiverse.messaging.outbox.spi.OutboxDeliveryContext;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkus.test.QuarkusExtensionTest;
import io.smallrye.common.annotation.Identifier;
import io.smallrye.mutiny.Uni;

/**
 * The relay closes its delivery every time the delivery loses its access, not only the first time: the dispatcher
 * opens the same delivery again after the restart.
 */
public class OutboxDeliveryLifecycleTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Sender.class, CollectorConnector.class,
                    SimpleStringMapper.class, CountingDeliveryFactory.class))
            .overrideConfigKey("mp.messaging.outgoing.test-channel.connector", "test-collector")
            .overrideConfigKey("mp.messaging.outgoing.test-channel.outbox.relay.delivery", "counting")
            .overrideConfigKey("mp.messaging.outgoing.test-channel.outbox.backoff.initial", "PT0.1S")
            .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql");

    @Inject
    Sender sender;

    @Inject
    @Identifier("counting")
    CountingDeliveryFactory deliveries;

    @Test
    void everyLostAccessClosesTheDelivery() {
        sender.send("a");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(deliveries.sent()).containsExactly("a");
            assertThat(deliveries.opens()).hasValue(1);
        });

        deliveries.loseAccess();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(deliveries.closes()).hasValue(1));

        // The restarted source hands out the next record, and the dispatcher opens the delivery again.
        sender.send("b");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(deliveries.sent()).containsExactly("a", "b");
            assertThat(deliveries.opens()).hasValue(2);
        });

        deliveries.loseAccess();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(deliveries.closes()).hasValue(2));
    }

    @ApplicationScoped
    public static class Sender {

        @Inject
        @Channel("test-channel")
        OutboxEmitter<String> emitter;

        @Transactional
        public void send(String payload) {
            emitter.sendAndAwait(payload);
        }
    }

    /** A delivery that acks every record at once, and counts how often it is opened and closed. */
    @Identifier("counting")
    @ApplicationScoped
    public static class CountingDeliveryFactory implements OutboxDelivery.Factory {

        // The test injects a client proxy: it must go through the methods, never read these fields.
        private final AtomicInteger opens = new AtomicInteger();
        private final AtomicInteger closes = new AtomicInteger();
        private final List<String> sent = new CopyOnWriteArrayList<>();
        private volatile OutboxDeliveryContext context;

        AtomicInteger opens() {
            return opens;
        }

        AtomicInteger closes() {
            return closes;
        }

        List<String> sent() {
            return sent;
        }

        void loseAccess() {
            context.getLostAccess().run();
        }

        @Override
        public OutboxDelivery create(OutboxDeliveryContext context) {
            this.context = context;
            return new OutboxDelivery() {
                @Override
                public Uni<Set<Long>> open() {
                    opens.incrementAndGet();
                    return Uni.createFrom().item(Set.of());
                }

                @Override
                public void send(OutboxRecord record, Message<?> message) {
                    sent.add(new String(record.getPayload(), StandardCharsets.UTF_8));
                    message.ack();
                }

                @Override
                public Uni<Void> close() {
                    closes.incrementAndGet();
                    return Uni.createFrom().voidItem();
                }
            };
        }
    }
}
