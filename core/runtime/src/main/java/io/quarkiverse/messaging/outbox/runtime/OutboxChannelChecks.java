package io.quarkiverse.messaging.outbox.runtime;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

import org.eclipse.microprofile.config.Config;

import io.quarkiverse.messaging.outbox.spi.HoldingWriter;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkiverse.messaging.outbox.spi.OutboxWriter;
import io.quarkiverse.messaging.outbox.spi.OutboxWriter.Feature;

/**
 * The startup checks of a channel against what its store can do. Each refuses a configuration the store can't honour,
 * instead of failing at the first send or ignoring a setting.
 */
final class OutboxChannelChecks {

    static final String RELAY_ENABLED = "outbox.relay.enabled";

    /** Settings that only the relay reads: exact names, and prefixes ending with a dot. */
    private static final List<String> RELAY_SETTINGS = List.of(
            "outbox.ordering", "outbox.retention.", "outbox.relay.", "outbox.max-attempts", "outbox.backoff.",
            "outbox.poll-interval", "outbox.lease-duration", "outbox.batch-size", "outbox.max-in-flight");

    private OutboxChannelChecks() {
    }

    /** Checks that need only the writer and the channel's configuration, before the relay is built. */
    static void checkWriter(String channel, Config channelConfig, OutboxWriter writer, OutboxConfig config) {
        String storeName = writer.getClass().getName();
        Set<Feature> features = writer.features();
        if (!(writer instanceof OutboxStore)) {
            if (explicitRelayEnabled(channelConfig).orElse(false)) {
                throw new IllegalStateException("The store of channel '" + channel + "', " + storeName
                        + ", is write-only: something else relays its records. Set " + RELAY_ENABLED
                        + "=false, or remove it");
            }
            Set<String> relaySettings = relaySettings(channelConfig);
            if (!relaySettings.isEmpty()) {
                throw new IllegalStateException("The store of channel '" + channel + "', " + storeName
                        + ", is write-only, so the relay settings " + relaySettings + " have no effect. Remove them");
            }
        }
        if (config.isOptimistic()) {
            if (!(writer instanceof HoldingWriter)) {
                throw new IllegalStateException("outbox.mode=optimistic on channel '" + channel + "' needs a store"
                        + " that holds records, but " + storeName + " does not implement "
                        + HoldingWriter.class.getName());
            }
            if (!config.relayEnabled()) {
                throw new IllegalStateException("outbox.mode=optimistic on channel '" + channel + "' needs the relay:"
                        + " it sends the records the direct send could not, but " + RELAY_ENABLED + " is false");
            }
            if (config.rollbackHandler().isPresent() && !features.contains(Feature.COMMIT_HOOK)) {
                throw new IllegalStateException("outbox.optimistic.rollback-handler is set on channel '" + channel
                        + "', but its store, " + storeName + ", cannot hook into the caller's transaction, so the"
                        + " handler would never be called. Remove it");
            }
        }
        if (OutboxConfig.removeAfterInsert(channelConfig) && !features.contains(Feature.REMOVE_AFTER_INSERT)) {
            throw new IllegalStateException("outbox.remove-after-insert=true is set on channel '" + channel
                    + "', but its store, " + storeName + ", does not support it");
        }
        // Only an explicit setting is checked: the default applies where the store supports it.
        if (OutboxConfig.lockedWriteSetting(channelConfig).orElse(false)) {
            if (!features.contains(Feature.LOCKED_WRITE)) {
                throw new IllegalStateException("The store of channel '" + channel + "', " + storeName
                        + ", does not support " + OutboxConfig.LOCKED_WRITE);
            }
            if (OutboxConfig.ORDERING_NONE.equals(config.ordering())) {
                throw new IllegalStateException(OutboxConfig.LOCKED_WRITE + "=true is set on channel '" + channel
                        + "', whose ordering is none: locked writes only order the records of ordered channels. Set"
                        + " outbox.ordering=key or strict, or remove " + OutboxConfig.LOCKED_WRITE);
            }
        }
        if (config.relayEnabled() && channelConfig != null && WriteOnlyConnector.NAME
                .equals(channelConfig.getOptionalValue("connector", String.class).orElse(null))) {
            throw new IllegalStateException("Channel '" + channel + "' uses the " + WriteOnlyConnector.NAME
                    + " connector, which sends nothing, but its relay is enabled. Set " + RELAY_ENABLED
                    + "=false, or use the connector of the broker");
        }
        if (features.contains(Feature.ASSIGNS_ID) && config.relayEnabled()) {
            throw new IllegalStateException("The store of channel '" + channel + "', " + storeName
                    + ", assigns the outbox ID itself, which the relay does not support. Set " + RELAY_ENABLED
                    + "=false");
        }
    }

    /** Checks that need the record source, once the relay's source is resolved. */
    static void checkSource(String channel, OutboxConfig config, String sourceId, boolean respectsClaims) {
        if (config.isOptimistic() && !respectsClaims) {
            // Holds work through claims. A source that reads the transaction log, such as Debezium, would send a held
            // record as soon as it is written.
            throw new IllegalStateException("outbox.mode=optimistic on channel '" + channel + "' needs a record source"
                    + " that honours claims, but outbox.relay.source is '" + sourceId + "', which does not");
        }
    }

    /** The value of {@code outbox.relay.enabled}, when the channel sets it. */
    static Optional<Boolean> explicitRelayEnabled(Config channelConfig) {
        return channelConfig == null ? Optional.empty()
                : channelConfig.getOptionalValue(RELAY_ENABLED, Boolean.class);
    }

    /** The relay settings the channel sets, other than {@code outbox.relay.enabled}. */
    static Set<String> relaySettings(Config channelConfig) {
        Set<String> found = new TreeSet<>();
        if (channelConfig == null) {
            return found;
        }
        for (String name : channelConfig.getPropertyNames()) {
            if (name.equals(RELAY_ENABLED)) {
                continue;
            }
            for (String setting : RELAY_SETTINGS) {
                boolean matches = setting.endsWith(".") ? name.startsWith(setting) : name.equals(setting);
                if (matches) {
                    found.add(name);
                    break;
                }
            }
        }
        return found;
    }
}
