package io.quarkiverse.messaging.outbox.store.mssql;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import io.quarkiverse.messaging.outbox.store.sql.LockKeys;
import io.quarkiverse.messaging.outbox.store.sql.LockStatement;

class MssqlOutboxDatabaseTest {

    @Test
    void theResourceIsTheLockKeyInHex() {
        assertThat(MssqlOutboxDatabase.resource(LockKeys.PROBE)).isEqualTo("outbox:19e8db70396dae27");
        assertThat(MssqlOutboxDatabase.resource(-1L)).isEqualTo("outbox:ffffffffffffffff");
        assertThat(MssqlOutboxDatabase.resource(1L)).isEqualTo("outbox:0000000000000001");
    }

    @Test
    void theLockIsACallThatWaitsAndTheTryFormDoesNot() {
        LockStatement lock = MssqlOutboxDatabase.APPLICATION_LOCK.lock(LockKeys.PROBE);
        assertThat(lock.call()).isTrue();
        assertThat(lock.parameters()).containsExactly("outbox:19e8db70396dae27");
        assertThat(lock.sql()).contains("@LockOwner = 'Transaction'", "@LockTimeout = -1;", "throw 51000");
        assertThat(MssqlOutboxDatabase.APPLICATION_LOCK.tryLock(LockKeys.PROBE).sql()).contains("@LockTimeout = 0;");
    }

    @Test
    void theLockTableUsesTableHints() {
        MssqlOutboxDatabase database = new MssqlOutboxDatabase();
        LockStatement lock = database.tableLock("locks", LockKeys.PROBE);
        assertThat(lock.sql()).isEqualTo("select slot from locks with (updlock, rowlock) where slot = ?");
        assertThat(lock.parameters()).containsExactly(3623);
        assertThat(database.tryTableLock("locks", LockKeys.PROBE).sql()).contains("nowait");
    }
}
