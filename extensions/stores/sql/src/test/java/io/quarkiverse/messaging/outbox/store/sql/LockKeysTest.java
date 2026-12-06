package io.quarkiverse.messaging.outbox.store.sql;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** The lock key is an on-disk contract: these values must never change. */
class LockKeysTest {

    @Test
    void theHashIsFnv1a64OfChannelNulScope() {
        assertThat(LockKeys.hash("orders", "k-1")).isEqualTo(0x492b23cadb6a3eb3L);
        assertThat(LockKeys.hash("orders", "")).isEqualTo(0xddc04b9f33c6b224L);
        assertThat(LockKeys.hash("commandes", "clé-é")).isEqualTo(0x3a0cfaba5def4e98L);
        assertThat(LockKeys.PROBE).isEqualTo(0x19e8db70396dae27L);
    }

    @Test
    void theSeparatorKeepsChannelAndKeyApart() {
        assertThat(LockKeys.hash("a", "bc")).isEqualTo(0xab40f6820d40b523L);
        assertThat(LockKeys.hash("ab", "c")).isEqualTo(0xfd61c083ef200867L);
    }

    @Test
    void slotsAreUnsigned() {
        assertThat(LockKeys.slot(0x492b23cadb6a3eb3L)).isEqualTo(3763);
        // Negative as a long
        assertThat(LockKeys.slot(0xddc04b9f33c6b224L)).isEqualTo(548);
        assertThat(LockKeys.slot(-1L)).isEqualTo(4095);
        assertThat(LockKeys.slot(LockKeys.PROBE)).isEqualTo(3623);
    }

    @Test
    void scopes() {
        assertThat(LockKeys.scope("strict", "k")).isEmpty();
        assertThat(LockKeys.scope("strict", null)).isEmpty();
        assertThat(LockKeys.scope("key", "k")).isEqualTo("k");
        assertThat(LockKeys.scope("key", null)).isNull();
        assertThat(LockKeys.scope("none", "k")).isNull();
    }

    @Test
    void numberedPlaceholders() {
        assertThat(new LockStatement("select 1 from pg_advisory_xact_lock(?, ?)", 1, 2).numberedSql())
                .isEqualTo("select 1 from pg_advisory_xact_lock(?1, ?2)");
    }
}
