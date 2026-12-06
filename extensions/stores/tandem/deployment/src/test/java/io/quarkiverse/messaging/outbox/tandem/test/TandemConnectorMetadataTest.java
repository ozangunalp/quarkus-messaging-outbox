package io.quarkiverse.messaging.outbox.tandem.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import org.apache.kafka.common.header.internals.RecordHeaders;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkiverse.messaging.outbox.OutboxMetadata;
import io.quarkiverse.messaging.outbox.tandem.TandemMetadata;
import io.quarkus.test.QuarkusExtensionTest;
import io.smallrye.reactive.messaging.amqp.OutgoingAmqpMetadata;
import io.smallrye.reactive.messaging.kafka.api.OutgoingKafkaRecordMetadata;
import io.smallrye.reactive.messaging.rabbitmq.OutgoingRabbitMQMetadata;
import io.vertx.core.json.JsonObject;

/**
 * Connector metadata on a Tandem channel: headers and correlation ids become row headers, and what a row can't carry
 * fails the send.
 */
public class TandemConnectorMetadataTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = TandemRows.extensionTest(Sender.class)
            .overrideConfigKey("mp.messaging.outgoing.events.connector", "outbox-write-only")
            .overrideConfigKey("mp.messaging.outgoing.events.outbox.store", "tandem");

    @Inject
    Sender sender;

    @Inject
    TandemRows rows;

    @BeforeEach
    void clear() {
        rows.clear();
    }

    @Test
    void kafkaHeadersBecomeRowHeaders() {
        RecordHeaders headers = new RecordHeaders();
        headers.add("tenant", "acme".getBytes(StandardCharsets.UTF_8));
        headers.add("correlation-id", "c-1".getBytes(StandardCharsets.UTF_8));
        sender.send(keyed("k-1", OutgoingKafkaRecordMetadata.builder().withHeaders(headers).build()));

        assertThat(rows.all()).singleElement().satisfies(row -> {
            assertThat(row.headers()).containsEntry("tenant", "acme")
                    .containsEntry("correlation-id", "c-1")
                    .containsEntry("content-type", "application/json");
            assertThat(row.correlationId()).as("Tandem's searchable column").isEqualTo("c-1");
        });
    }

    @Test
    void aKafkaKeyEqualToTheOutboxKeyIsAccepted() {
        sender.send(keyed("k-2", OutgoingKafkaRecordMetadata.builder().withKey("k-2").build()));

        assertThat(rows.all()).singleElement().satisfies(row -> assertThat(row.aggregateId()).isEqualTo("k-2"));
    }

    @Test
    void aKafkaKeyThatIsNotTheOutboxKeyFailsTheSend() {
        assertRefused(Message.of(payload(), Metadata.of(OutgoingKafkaRecordMetadata.builder().withKey("k-3").build())),
                "The Kafka key 'k-3' is not the outbox key (the message has none)");
    }

    @Test
    void aKafkaTopicFailsTheSend() {
        assertRefused(keyed("k-4", OutgoingKafkaRecordMetadata.builder().withTopic("orders").build()),
                "The Kafka topic 'orders' has no place in a Tandem row");
    }

    @Test
    void aKafkaTimestampFailsTheSend() {
        assertRefused(keyed("k-5", OutgoingKafkaRecordMetadata.builder().withTimestamp(Instant.now()).build()),
                "The Kafka timestamp has no place in a Tandem row");
    }

    @Test
    void aKafkaHeaderThatIsNotUtf8FailsTheSend() {
        RecordHeaders headers = new RecordHeaders();
        headers.add("blob", new byte[] { (byte) 0xC3, (byte) 0x28 });
        assertRefused(keyed("k-6", OutgoingKafkaRecordMetadata.builder().withHeaders(headers).build()),
                "the Kafka header 'blob' is not valid UTF-8");
    }

    @Test
    void amqpPropertiesAndCorrelationIdBecomeRowHeaders() {
        sender.send(keyed("k-7", OutgoingAmqpMetadata.builder()
                .withApplicationProperties(new JsonObject().put("tenant", "acme").put("version", 2))
                .withCorrelationId("c-7")
                .withContentType("application/json")
                .withGroupId("k-7")
                .build()));

        assertThat(rows.all()).singleElement().satisfies(row -> {
            assertThat(row.headers()).containsEntry("tenant", "acme")
                    .containsEntry("version", "2")
                    .containsEntry("correlation-id", "c-7");
            assertThat(row.correlationId()).isEqualTo("c-7");
        });
    }

    @Test
    void anAmqpAddressFailsTheSend() {
        assertRefused(keyed("k-8", OutgoingAmqpMetadata.builder().withAddress("orders").build()),
                "The AMQP address 'orders' has no place in a Tandem row");
    }

    @Test
    void anAmqpTtlFailsTheSend() {
        assertRefused(keyed("k-9", OutgoingAmqpMetadata.builder().withTtl(1000).build()),
                "The AMQP TTL has no place in a Tandem row");
    }

    @Test
    void anotherContentTypeFailsTheSend() {
        assertRefused(keyed("k-10", OutgoingAmqpMetadata.builder().withContentType("text/plain").build()),
                "sets the content type 'text/plain', but the payload is mapped as 'application/json'");
    }

    @Test
    void rabbitMQHeadersAndCorrelationIdBecomeRowHeaders() {
        sender.send(keyed("k-11", OutgoingRabbitMQMetadata.builder()
                .withHeader("tenant", "acme")
                .withCorrelationId("c-11")
                .withRoutingKey("k-11")
                .build()));

        assertThat(rows.all()).singleElement().satisfies(row -> {
            assertThat(row.headers()).containsEntry("tenant", "acme").containsEntry("correlation-id", "c-11");
            assertThat(row.correlationId()).isEqualTo("c-11");
        });
    }

    @Test
    void aRabbitMQExchangeFailsTheSend() {
        assertRefused(keyed("k-12", OutgoingRabbitMQMetadata.builder().withExchange("orders").build()),
                "The RabbitMQ exchange 'orders' has no place in a Tandem row");
    }

    @Test
    void aRabbitMQPriorityFailsTheSend() {
        assertRefused(keyed("k-13", OutgoingRabbitMQMetadata.builder().withPriority(5).build()),
                "The RabbitMQ priority has no place in a Tandem row");
    }

    @Test
    void aHeaderNamedLikeACloudEventsAttributeFailsTheSend() {
        assertRefused(keyed("k-14", OutgoingRabbitMQMetadata.builder().withHeader("ce_id", "x").build()),
                "is named 'ce_id', which is a CloudEvents attribute");
        assertRefused(keyed("k-15", OutgoingAmqpMetadata.builder()
                .withApplicationProperties(new JsonObject().put("cloudEvents_type", "x")).build()),
                "is named 'cloudEvents_type', which is a CloudEvents attribute");
    }

    @Test
    void aHeaderWithTandemsPrefixFailsTheSend() {
        assertRefused(keyed("k-16", OutgoingRabbitMQMetadata.builder().withHeader("tandem-id", "x").build()),
                "reserves the 'tandem-' prefix");
    }

    @Test
    void aContentTypeHeaderMustMatchTheMapper() {
        sender.send(keyed("k-17", OutgoingRabbitMQMetadata.builder().withHeader("content-type", "application/json")
                .build()));
        assertThat(rows.all()).hasSize(1);
        rows.clear();

        assertRefused(keyed("k-18", OutgoingRabbitMQMetadata.builder().withHeader("content-type", "text/csv").build()),
                "sets the content type 'text/csv'");
    }

    @Test
    void aSeqOrALockedWriteWithoutAKeyFailsTheSend() {
        assertRefused(Message.of(payload(), Metadata.of(TandemMetadata.withSeq(1))),
                "TandemMetadata sets a seq, but the message has no key");
        assertRefused(Message.of(payload(), Metadata.of(TandemMetadata.withLockedWrite(true))),
                "TandemMetadata asks for a locked write, but the message has no key");
    }

    @Test
    void anAggregateTypeLongerThanTheColumnFailsTheSend() {
        assertRefused(keyed("k-19", TandemMetadata.withAggregateType("x".repeat(256))),
                "aggregateType exceeds 255 chars");
    }

    private void assertRefused(Message<Map<String, String>> message, String reason) {
        assertThatThrownBy(() -> sender.send(message))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Cannot write the message of channel 'events' to Tandem")
                .hasMessageContaining(reason);
        assertThat(rows.all()).as("nothing written").isEmpty();
    }

    private static Message<Map<String, String>> keyed(String key, Object connectorMetadata) {
        return Message.of(payload(), Metadata.of(OutboxMetadata.withKey(key), connectorMetadata));
    }

    private static Map<String, String> payload() {
        return Map.of("hello", "tandem");
    }

    @ApplicationScoped
    public static class Sender {

        @Inject
        @Channel("events")
        OutboxEmitter<Map<String, String>> events;

        @Transactional
        void send(Message<Map<String, String>> message) {
            events.sendMessageAndAwait(message);
        }
    }
}
