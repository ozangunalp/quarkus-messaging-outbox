package io.quarkiverse.messaging.outbox.tandem;

import java.util.Map;

import org.eclipse.microprofile.reactive.messaging.Metadata;

import com.codingful.tandem.core.TandemHeaders;
import com.rabbitmq.client.AMQP;

import io.smallrye.reactive.messaging.rabbitmq.OutgoingRabbitMQMetadata;

/**
 * RabbitMQ headers become row headers, and the correlation id fills Tandem's {@code correlation-id}. The routing key
 * may be the outbox key. The exchange and every other property have no place in a row.
 */
final class RabbitMQMetadataMapping implements ConnectorMetadataMapping {

    @Override
    public void apply(Metadata metadata, RowHeaders row) {
        var found = metadata.get(OutgoingRabbitMQMetadata.class);
        if (found.isEmpty()) {
            return;
        }
        OutgoingRabbitMQMetadata rabbit = found.get();
        rabbit.getExchange().ifPresent(exchange -> row.unsupported("The RabbitMQ exchange '" + exchange + "'"));
        String routingKey = rabbit.getRoutingKey();
        if (routingKey != null && !routingKey.isEmpty()) {
            row.key(routingKey, "The RabbitMQ routing key");
        }
        AMQP.BasicProperties properties = rabbit.getProperties();
        if (properties == null) {
            return;
        }
        unsupportedIfSet(row, "The RabbitMQ content encoding", properties.getContentEncoding());
        unsupportedIfSet(row, "The RabbitMQ delivery mode", properties.getDeliveryMode());
        unsupportedIfSet(row, "The RabbitMQ priority", properties.getPriority());
        unsupportedIfSet(row, "The RabbitMQ reply-to", properties.getReplyTo());
        unsupportedIfSet(row, "The RabbitMQ expiration", properties.getExpiration());
        unsupportedIfSet(row, "The RabbitMQ message id", properties.getMessageId());
        unsupportedIfSet(row, "The RabbitMQ timestamp", properties.getTimestamp());
        unsupportedIfSet(row, "The RabbitMQ type", properties.getType());
        unsupportedIfSet(row, "The RabbitMQ user id", properties.getUserId());
        unsupportedIfSet(row, "The RabbitMQ app id", properties.getAppId());
        unsupportedIfSet(row, "The RabbitMQ cluster id", properties.getClusterId());
        row.contentType(properties.getContentType(), "The RabbitMQ content type");
        if (properties.getCorrelationId() != null) {
            row.put(TandemHeaders.CORRELATION_ID, properties.getCorrelationId(), "The RabbitMQ correlation id");
        }
        Map<String, Object> headers = properties.getHeaders();
        if (headers != null) {
            for (Map.Entry<String, Object> header : headers.entrySet()) {
                Object value = header.getValue();
                row.put(header.getKey(), value == null ? null : String.valueOf(value), "The RabbitMQ header");
            }
        }
    }

    private static void unsupportedIfSet(RowHeaders row, String what, Object value) {
        if (value != null) {
            row.unsupported(what);
        }
    }
}
