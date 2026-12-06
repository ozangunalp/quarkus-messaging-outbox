package io.quarkiverse.messaging.outbox.tandem;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

import com.codingful.tandem.core.CloudEventsHeaders;
import com.codingful.tandem.core.RawHeaders;
import com.codingful.tandem.core.TandemHeaders;

/**
 * The headers of one Tandem row, collected from the message's connector metadata. Refuses, with the channel's name,
 * whatever a Tandem row can't carry: the send fails rather than losing it.
 */
final class RowHeaders {

    private final String channel;
    private final String key;
    private final String contentType;
    private final Map<String, String> headers = new LinkedHashMap<>();

    RowHeaders(String channel, String key, String contentType) {
        this.channel = channel;
        this.key = key;
        this.contentType = contentType;
    }

    /**
     * Adds a header. Refuses a name Tandem reserves, and a name set twice with different values.
     *
     * @param source what set it, for the failure message, such as "a Kafka header"
     */
    void put(String name, String value, String source) {
        if (value == null) {
            throw refused(source + " '" + name + "' has no value, and Tandem headers are strings");
        }
        String lower = name.toLowerCase(Locale.ROOT);
        if (lower.startsWith(RawHeaders.PREFIX)) {
            throw refused(source + " is named '" + name + "', but Tandem reserves the '" + RawHeaders.PREFIX
                    + "' prefix for its own headers");
        }
        if (lower.startsWith(CloudEventsHeaders.BINARY_PREFIX)
                || lower.startsWith(CloudEventsHeaders.AMQP_BINARY_PREFIX.toLowerCase(Locale.ROOT))) {
            throw refused(source + " is named '" + name + "', which is a CloudEvents attribute that Tandem's relay"
                    + " sets itself");
        }
        if (lower.equals(TandemHeaders.CONTENT_TYPE)) {
            contentType(value, source);
            return;
        }
        String previous = headers.putIfAbsent(name, value);
        if (previous != null && !previous.equals(value)) {
            throw refused(source + " sets '" + name + "' twice, with different values");
        }
    }

    /** Checks a content type the message carries against the mapper's: the row stores the mapper's. */
    void contentType(String value, String source) {
        if (value != null && !value.equalsIgnoreCase(contentType)) {
            throw refused(source + " sets the content type '" + value + "', but the payload is mapped as '"
                    + contentType + "'");
        }
    }

    /** Checks a key the message carries against the record's: the row's aggregate id is the record's key. */
    void key(String connectorKey, String source) {
        if (connectorKey != null && !connectorKey.equals(key)) {
            throw refused(source + " '" + connectorKey + "' is not the outbox key"
                    + (key == null ? " (the message has none)" : " ('" + key + "')")
                    + ". Set the key with OutboxMetadata.withKey, or add the connector's outbox extension");
        }
    }

    /** Refuses metadata a Tandem row has no place for. */
    void unsupported(String what) {
        throw refused(what + " has no place in a Tandem row: Tandem's relay picks the destination and sets the"
                + " message's properties. Remove it from the message");
    }

    IllegalArgumentException refused(String reason) {
        return new IllegalArgumentException("Cannot write the message of channel '" + channel + "' to Tandem: "
                + reason);
    }

    Map<String, String> asMap() {
        return Collections.unmodifiableMap(headers);
    }

    String channel() {
        return Objects.requireNonNull(channel);
    }
}
