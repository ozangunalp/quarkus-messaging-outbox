package io.quarkiverse.messaging.outbox.store.sql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

class LockedWriteTest {

    final List<String> warnings = new ArrayList<>();

    final KeyLock lock = KeyLock.choose("orders", "table", "mysql", List.of(), "outbox_key_lock");

    @Test
    void anExplicitSettingFailsWhenTheLockCannotBeSetUp() {
        assertThatThrownBy(() -> LockedWrite.setUp("orders", true, "key", this::missingTable, warnings::add))
                .hasMessage("The lock table is missing");
        assertThat(warnings).isEmpty();
    }

    @Test
    void theDefaultRunsUnlockedWithAWarning() {
        assertThat(LockedWrite.setUp("orders", false, "key", this::missingTable, warnings::add)).isNull();
        assertThat(warnings).singleElement().asString().contains(
                "Channel 'orders' runs without locked writes, which are on by default for outbox.ordering=key",
                "The lock table is missing", "outbox.locked-write=false", "outbox.locked-write=true");
    }

    @Test
    void strictChannelsWarnThatEveryWriteWaits() {
        assertThat(LockedWrite.setUp("orders", true, "strict", () -> lock, warnings::add)).isSameAs(lock);
        assertThat(warnings).singleElement().asString()
                .contains("Channel 'orders' has locked writes with outbox.ordering=strict");

        warnings.clear();
        assertThat(LockedWrite.setUp("orders", false, "key", () -> lock, warnings::add)).isSameAs(lock);
        assertThat(warnings).isEmpty();
    }

    private KeyLock missingTable() {
        throw new IllegalStateException("The lock table is missing");
    }
}
