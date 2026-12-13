package io.quarkiverse.messaging.outbox.test;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.quarkiverse.messaging.outbox.runtime.OutboxConfig;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfigBuilder;

public class OutboxConfigParsingTest {

    @Test
    void e5_defaultValues() {
        OutboxConfig config = OutboxConfig.defaults();
        assertThat(config.batchSize()).isEqualTo(100);
        assertThat(config.maxAttempts()).isEqualTo(-1);
        assertThat(config.backoffInitial()).isEqualTo(Duration.ofSeconds(1));
        assertThat(config.backoffMax()).isEqualTo(Duration.ofMinutes(1));
        assertThat(config.pollInterval()).isEqualTo(Duration.ofSeconds(5));
        assertThat(config.leaseDuration()).isEqualTo(Duration.ofSeconds(30));
        assertThat(config.ordering()).isEqualTo("strict");
        assertThat(config.retention()).isEqualTo("delete");
        assertThat(config.maxInFlight()).isEqualTo(1024);
    }

    static org.eclipse.microprofile.config.Config channel(Map<String, String> values) {
        return new SmallRyeConfigBuilder().withSources(new PropertiesConfigSource(values, "channel", 100)).build();
    }

    @Test
    void removeAfterInsertRequiresTheRelayToBeDisabled() {
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> OutboxConfig.from(channel(Map.of(
                "outbox.remove-after-insert", "true"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("outbox.relay.enabled=false");

        var config = channel(Map.of("outbox.remove-after-insert", "true", "outbox.relay.enabled", "false"));
        assertThat(OutboxConfig.from(config).relayEnabled()).isFalse();
        assertThat(OutboxConfig.removeAfterInsert(config)).isTrue();
        assertThat(OutboxConfig.removeAfterInsert(channel(Map.of()))).isFalse();
    }

    @Test
    void lockedWriteDefaults() {
        // On by default for key channels whose relay polls the table.
        assertThat(OutboxConfig.lockedWrite(channel(Map.of("outbox.ordering", "key")))).isTrue();
        assertThat(OutboxConfig.lockedWriteSetting(channel(Map.of("outbox.ordering", "key")))).isEmpty();
        // Off for strict and none, a disabled relay, a relay reading the transaction log, and optimistic mode.
        assertThat(OutboxConfig.lockedWrite(channel(Map.of()))).isFalse();
        assertThat(OutboxConfig.lockedWrite(channel(Map.of("outbox.ordering", "none")))).isFalse();
        assertThat(OutboxConfig.lockedWrite(channel(Map.of("outbox.ordering", "key",
                "outbox.relay.enabled", "false")))).isFalse();
        assertThat(OutboxConfig.lockedWrite(channel(Map.of("outbox.ordering", "key",
                "outbox.relay.source", "debezium")))).isFalse();
        assertThat(OutboxConfig.lockedWrite(channel(Map.of("outbox.mode", "optimistic")))).isFalse();
        assertThat(OutboxConfig.lockedWriteByDefault(channel(Map.of("outbox.ordering", "key")), false)).isFalse();
        // An explicit setting wins.
        assertThat(OutboxConfig.lockedWrite(channel(Map.of("outbox.ordering", "key",
                "outbox.locked-write", "false")))).isFalse();
        assertThat(OutboxConfig.lockedWrite(channel(Map.of("outbox.ordering", "key",
                "outbox.relay.enabled", "false", "outbox.locked-write", "true")))).isTrue();
    }

    @Test
    void lockedWriteSettings() {
        var none = channel(Map.of());
        assertThat(OutboxConfig.lockedWrite(none)).isFalse();
        assertThat(OutboxConfig.lockedWriteLock(none)).isEqualTo("auto");

        var set = channel(Map.of("outbox.locked-write", "true", "outbox.locked-write.lock", "table"));
        assertThat(OutboxConfig.lockedWrite(set)).isTrue();
        assertThat(OutboxConfig.lockedWriteLock(set)).isEqualTo("table");
        assertThat(OutboxConfig.lockedWriteLock(channel(Map.of("outbox.locked-write.lock", "native"))))
                .isEqualTo("native");

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> OutboxConfig.from(channel(Map.of(
                "outbox.locked-write", "true", "outbox.locked-write.lock", "advisory"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("outbox.locked-write.lock")
                .hasMessageContaining("auto, native, table");
    }

    @Test
    void orderingDefaults() {
        assertThat(OutboxConfig.ordering(null)).isEqualTo("strict");
        assertThat(OutboxConfig.ordering(channel(Map.of()))).isEqualTo("strict");
        assertThat(OutboxConfig.ordering(channel(Map.of("outbox.mode", "optimistic")))).isEqualTo("none");
        assertThat(OutboxConfig.ordering(channel(Map.of("outbox.ordering", "key")))).isEqualTo("key");
    }

    @Test
    void e5_customValues() {
        OutboxConfig config = new OutboxConfig(50, 5, Duration.ofMillis(500), Duration.ofSeconds(30),
                Duration.ofSeconds(10), Duration.ofMinutes(1), "key", "keep", 512);
        assertThat(config.batchSize()).isEqualTo(50);
        assertThat(config.maxAttempts()).isEqualTo(5);
        assertThat(config.backoffInitial()).isEqualTo(Duration.ofMillis(500));
        assertThat(config.backoffMax()).isEqualTo(Duration.ofSeconds(30));
        assertThat(config.pollInterval()).isEqualTo(Duration.ofSeconds(10));
        assertThat(config.leaseDuration()).isEqualTo(Duration.ofMinutes(1));
        assertThat(config.ordering()).isEqualTo("key");
        assertThat(config.retention()).isEqualTo("keep");
        assertThat(config.maxInFlight()).isEqualTo(512);
    }

    // ISO-8601 durations: the plain SmallRye config of these tests has no converter for "10s".
    @Test
    void optimisticModeDefaults() {
        OutboxConfig config = OutboxConfig.from(channel(Map.of("outbox.mode", "optimistic")));
        assertThat(config.isOptimistic()).isTrue();
        assertThat(config.mode()).isEqualTo("optimistic");
        assertThat(config.ordering()).isEqualTo("none");
        assertThat(config.ackWait()).isEqualTo(Duration.ofMillis(50));
        assertThat(config.maxHold()).isEqualTo(Duration.ofMinutes(3));
        assertThat(config.rollbackHandler()).isEmpty();
    }

    @Test
    void optimisticModeCustomValues() {
        OutboxConfig config = OutboxConfig.from(channel(Map.of(
                "outbox.mode", "optimistic",
                "outbox.optimistic.ack-wait", "PT0S",
                "outbox.optimistic.max-hold", "PT30S",
                "outbox.optimistic.rollback-handler", "compensate")));
        assertThat(config.ackWait()).isZero();
        assertThat(config.maxHold()).isEqualTo(Duration.ofSeconds(30));
        assertThat(config.rollbackHandler()).contains("compensate");
    }

    @Test
    void fallbackIsADeprecatedAliasOfOptimistic() {
        OutboxConfig config = OutboxConfig.from(channel(Map.of(
                "outbox.mode", "fallback",
                "outbox.fallback.timeout", "PT2S")));
        assertThat(config.isOptimistic()).isTrue();
        assertThat(config.mode()).isEqualTo("optimistic");
        // The old timeout is read as the ack wait, unless the new key is set.
        assertThat(config.ackWait()).isEqualTo(Duration.ofSeconds(2));

        config = OutboxConfig.from(channel(Map.of(
                "outbox.mode", "fallback",
                "outbox.fallback.timeout", "PT2S",
                "outbox.optimistic.ack-wait", "PT0.1S")));
        assertThat(config.ackWait()).isEqualTo(Duration.ofMillis(100));
    }

    @Test
    void optimisticModeRejectsOrderingAndBadDurations() {
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> OutboxConfig.from(channel(Map.of(
                "outbox.mode", "optimistic", "outbox.ordering", "key"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("outbox.ordering=none");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> OutboxConfig.from(channel(Map.of(
                "outbox.mode", "optimistic", "outbox.optimistic.max-hold", "PT0S"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("max-hold");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> OutboxConfig.from(channel(Map.of(
                "outbox.mode", "eventually"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("transactional, optimistic, fallback");
    }
}
