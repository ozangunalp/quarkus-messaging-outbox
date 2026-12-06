package io.quarkiverse.messaging.outbox.tandem;

import java.util.Map;

import org.eclipse.microprofile.reactive.messaging.Metadata;

import com.codingful.tandem.core.TandemHeaders;

import io.smallrye.reactive.messaging.amqp.OutgoingAmqpMetadata;
import io.vertx.core.json.JsonObject;

/**
 * AMQP application properties become row headers, and the correlation id fills Tandem's {@code correlation-id}. Every
 * other property, and the address, has no place in a row.
 */
final class AmqpMetadataMapping implements ConnectorMetadataMapping {

    @Override
    public void apply(Metadata metadata, RowHeaders row) {
        var found = metadata.get(OutgoingAmqpMetadata.class);
        if (found.isEmpty()) {
            return;
        }
        OutgoingAmqpMetadata amqp = found.get();
        if (amqp.getAddress() != null) {
            row.unsupported("The AMQP address '" + amqp.getAddress() + "'");
        }
        unsupportedIfSet(row, "The AMQP subject", amqp.getSubject());
        unsupportedIfSet(row, "The AMQP message id", amqp.getMessageId());
        unsupportedIfSet(row, "The AMQP user id", amqp.getUserId());
        unsupportedIfSet(row, "The AMQP reply-to", amqp.getReplyTo());
        unsupportedIfSet(row, "The AMQP reply-to group id", amqp.getReplyToGroupId());
        unsupportedIfSet(row, "The AMQP content encoding", amqp.getContentEncoding());
        if (amqp.isDurable()) {
            row.unsupported("The AMQP durable flag");
        }
        // Proton reports its default priority when the message has none.
        if (amqp.getPriority() != org.apache.qpid.proton.message.Message.DEFAULT_PRIORITY) {
            row.unsupported("The AMQP priority");
        }
        if (amqp.getTtl() > 0) {
            row.unsupported("The AMQP TTL");
        }
        if (amqp.getExpiryTime() > 0) {
            row.unsupported("The AMQP expiry time");
        }
        if (amqp.getCreationTime() > 0) {
            row.unsupported("The AMQP creation time");
        }
        if (amqp.getGroupSequence() > 0) {
            row.unsupported("The AMQP group sequence");
        }
        if (notEmpty(amqp.getDeliveryAnnotations() == null ? null : amqp.getDeliveryAnnotations().getValue())) {
            row.unsupported("AMQP delivery annotations");
        }
        if (notEmpty(amqp.getMessageAnnotations() == null ? null : amqp.getMessageAnnotations().getValue())) {
            row.unsupported("AMQP message annotations");
        }
        if (notEmpty(amqp.getFooter() == null ? null : amqp.getFooter().getValue())) {
            row.unsupported("An AMQP footer");
        }
        row.key(amqp.getGroupId(), "The AMQP group id");
        row.contentType(amqp.getContentType(), "The AMQP content type");
        if (amqp.getCorrelationId() != null) {
            row.put(TandemHeaders.CORRELATION_ID, amqp.getCorrelationId(), "The AMQP correlation id");
        }
        JsonObject properties = amqp.getProperties();
        if (properties != null) {
            for (Map.Entry<String, Object> property : properties) {
                Object value = property.getValue();
                row.put(property.getKey(), value == null ? null : String.valueOf(value),
                        "The AMQP application property");
            }
        }
    }

    private static void unsupportedIfSet(RowHeaders row, String what, String value) {
        if (value != null) {
            row.unsupported(what);
        }
    }

    private static boolean notEmpty(Map<?, ?> map) {
        return map != null && !map.isEmpty();
    }
}
