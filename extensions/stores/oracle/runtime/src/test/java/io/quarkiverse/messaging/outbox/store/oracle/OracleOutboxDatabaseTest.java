package io.quarkiverse.messaging.outbox.store.oracle;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import io.quarkiverse.messaging.outbox.store.sql.LockKeys;
import io.quarkiverse.messaging.outbox.store.sql.LockStatement;

class OracleOutboxDatabaseTest {

    @Test
    void theLockIdIsInTheRangeOfUserLocks() {
        assertThat(OracleOutboxDatabase.lockId(LockKeys.PROBE)).isEqualTo(963489319);
        assertThat(OracleOutboxDatabase.lockId(-1L)).isEqualTo(1073741823);
        assertThat(OracleOutboxDatabase.lockId(1L << 30)).isZero();
    }

    @Test
    void theLockIsACallThatWaitsAndTheTryFormDoesNot() {
        LockStatement lock = OracleOutboxDatabase.USER_LOCK.lock(LockKeys.PROBE);
        assertThat(lock.call()).isTrue();
        assertThat(lock.parameters()).containsExactly(963489319);
        assertThat(lock.sql()).contains("dbms_lock.request(?, dbms_lock.x_mode, dbms_lock.maxwait, true)",
                "not in (0, 4)", "raise_application_error");
        assertThat(OracleOutboxDatabase.USER_LOCK.tryLock(LockKeys.PROBE).sql())
                .contains("dbms_lock.request(?, dbms_lock.x_mode, 0, true)");
        assertThat(OracleOutboxDatabase.USER_LOCK.requirements()).contains("grant execute on sys.dbms_lock");
    }
}
