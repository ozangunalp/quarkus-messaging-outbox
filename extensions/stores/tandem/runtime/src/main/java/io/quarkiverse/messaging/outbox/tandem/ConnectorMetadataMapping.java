package io.quarkiverse.messaging.outbox.tandem;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import org.eclipse.microprofile.reactive.messaging.Metadata;

/**
 * Maps one connector's outgoing metadata onto a Tandem row's headers, or refuses it. Each implementation names a
 * connector's classes, so it is loaded only when that connector is on the class path.
 */
interface ConnectorMetadataMapping {

    void apply(Metadata metadata, RowHeaders row);

    /** The mappings whose connector is on the class path. */
    static List<ConnectorMetadataMapping> available() {
        List<ConnectorMetadataMapping> mappings = new ArrayList<>();
        addIfPresent(mappings, "io.smallrye.reactive.messaging.kafka.api.OutgoingKafkaRecordMetadata",
                () -> new KafkaMetadataMapping());
        addIfPresent(mappings, "io.smallrye.reactive.messaging.amqp.OutgoingAmqpMetadata",
                () -> new AmqpMetadataMapping());
        addIfPresent(mappings, "io.smallrye.reactive.messaging.rabbitmq.OutgoingRabbitMQMetadata",
                () -> new RabbitMQMetadataMapping());
        return List.copyOf(mappings);
    }

    private static void addIfPresent(List<ConnectorMetadataMapping> mappings, String metadataClass,
            Supplier<ConnectorMetadataMapping> mapping) {
        try {
            Class.forName(metadataClass, false, ConnectorMetadataMapping.class.getClassLoader());
        } catch (ClassNotFoundException | LinkageError e) {
            return;
        }
        mappings.add(mapping.get());
    }
}
