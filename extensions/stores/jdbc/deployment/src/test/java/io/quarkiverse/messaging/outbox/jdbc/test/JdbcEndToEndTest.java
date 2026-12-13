package io.quarkiverse.messaging.outbox.jdbc.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkiverse.messaging.outbox.OutboxMetadata;
import io.quarkus.test.QuarkusExtensionTest;

/**
 * From {@code OutboxEmitter} to the connector through the JDBC store and the relay, with no {@code outbox.store}
 * set: with no Hibernate store installed, the JDBC store is the default.
 */
public class JdbcEndToEndTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Sender.class, CollectorConnector.class))
            .overrideConfigKey("mp.messaging.outgoing.orders.connector", "test-collector")
            .overrideConfigKey("mp.messaging.outgoing.orders.outbox.ordering", "key")
            .overrideConfigKey("mp.messaging.outgoing.orders.outbox.poll-interval", "100ms")
            .overrideConfigKey("quarkus.messaging-outbox.jdbc.create-tables", "true")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql");

    @Inject
    Sender sender;

    @Inject
    @Any
    CollectorConnector collector;

    @BeforeEach
    void clear() {
        collector.clear();
    }

    @Test
    void recordsAreRelayedInKeyOrder() {
        sender.sendAll(List.of("a:1", "b:1", "a:2", "b:2", "a:3"));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(collector.received()).hasSize(5));
        assertThat(payloadsOf("a")).containsExactly("a:1", "a:2", "a:3");
        assertThat(payloadsOf("b")).containsExactly("b:1", "b:2");
        assertThat(collector.received()).allSatisfy(m -> assertThat(m.getMetadata(OutboxMetadata.class)
                .flatMap(OutboxMetadata::getId)).isPresent());
    }

    @Test
    void aRolledBackTransactionSendsNothing() {
        assertThatThrownBy(() -> sender.sendThenRollBack("gone:1")).hasMessage("roll back");
        sender.sendAll(List.of("kept:1"));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(collector.received()).hasSize(1));
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(collector.received().stream().map(m -> (Object) m.getPayload()).toList())
                        .containsExactly("kept:1"));
    }

    private List<Object> payloadsOf(String key) {
        return collector.received().stream()
                .filter(m -> m.getMetadata(OutboxMetadata.class).flatMap(OutboxMetadata::getKey).orElse("").equals(key))
                .map(Message::getPayload)
                .map(Object.class::cast)
                .toList();
    }

    @ApplicationScoped
    public static class Sender {

        @Inject
        @Channel("orders")
        OutboxEmitter<String> emitter;

        /** Sends each "key:value" payload under its key, in one transaction. */
        @Transactional
        public void sendAll(List<String> payloads) {
            for (String payload : payloads) {
                emitter.sendAndAwait(payload.substring(0, payload.indexOf(':')), payload);
            }
        }

        @Transactional
        public void sendThenRollBack(String payload) {
            emitter.sendAndAwait(payload.substring(0, payload.indexOf(':')), payload);
            throw new IllegalStateException("roll back");
        }
    }
}
