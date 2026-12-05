package io.quarkiverse.messaging.outbox.spi;

import java.util.Optional;

import org.eclipse.microprofile.config.Config;

/** What a {@link OutboxWriter.Factory} knows about the channel it creates a writer for. */
public class OutboxStoreContext {

    private final String channel;
    private final Config channelConfig;
    private final String relayInstanceId;
    private final String contentType;

    public OutboxStoreContext(String channel, Config channelConfig, String relayInstanceId) {
        this(channel, channelConfig, relayInstanceId, null);
    }

    /**
     * @param contentType the content type of the payloads the channel's mapper produces, or {@code null} when the
     *        mapper doesn't say
     */
    public OutboxStoreContext(String channel, Config channelConfig, String relayInstanceId, String contentType) {
        this.channel = channel;
        this.channelConfig = channelConfig;
        this.relayInstanceId = relayInstanceId;
        this.contentType = contentType;
    }

    public String getChannel() {
        return channel;
    }

    public Config getChannelConfig() {
        return channelConfig;
    }

    public String getRelayInstanceId() {
        return relayInstanceId;
    }

    /**
     * The content type of the payloads the channel's {@link OutboxRecordMapper} produces, from
     * {@link OutboxRecordMapper#contentType()}. A store that accepts only some payloads, for example JSON, refuses the
     * others at startup, from its factory.
     */
    public Optional<String> getContentType() {
        return Optional.ofNullable(contentType);
    }
}
