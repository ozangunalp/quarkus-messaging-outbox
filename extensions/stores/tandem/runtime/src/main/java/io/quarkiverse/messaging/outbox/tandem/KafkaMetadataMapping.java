package io.quarkiverse.messaging.outbox.tandem;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import org.apache.kafka.common.header.Header;
import org.eclipse.microprofile.reactive.messaging.Metadata;

import io.smallrye.reactive.messaging.kafka.api.OutgoingKafkaRecordMetadata;

/** Kafka record headers become row headers. A topic, partition or timestamp has no place in a row. */
final class KafkaMetadataMapping implements ConnectorMetadataMapping {

    @Override
    public void apply(Metadata metadata, RowHeaders row) {
        var found = metadata.get(OutgoingKafkaRecordMetadata.class);
        if (found.isEmpty()) {
            return;
        }
        OutgoingKafkaRecordMetadata<?> kafka = found.get();
        if (kafka.getTopic() != null) {
            row.unsupported("The Kafka topic '" + kafka.getTopic() + "'");
        }
        if (kafka.getPartition() >= 0) {
            row.unsupported("The Kafka partition " + kafka.getPartition());
        }
        if (kafka.getTimestamp() != null) {
            row.unsupported("The Kafka timestamp");
        }
        Object key = kafka.getKey();
        if (key != null) {
            row.key(key instanceof byte[] bytes ? Base64.getEncoder().encodeToString(bytes) : String.valueOf(key),
                    "The Kafka key");
        }
        if (kafka.getHeaders() != null) {
            for (Header header : kafka.getHeaders()) {
                row.put(header.key(), header.value() == null ? null : utf8(header, row), "The Kafka header");
            }
        }
    }

    private static String utf8(Header header, RowHeaders row) {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(header.value()))
                    .toString();
        } catch (CharacterCodingException e) {
            throw row.refused("the Kafka header '" + header.key() + "' is not valid UTF-8, and Tandem headers are"
                    + " strings");
        }
    }
}
