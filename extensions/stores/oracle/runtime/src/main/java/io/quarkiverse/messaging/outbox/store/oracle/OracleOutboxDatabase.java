package io.quarkiverse.messaging.outbox.store.oracle;

import java.util.Optional;
import java.util.Set;

import jakarta.inject.Singleton;

import io.quarkiverse.messaging.outbox.store.sql.DatabaseKinds;
import io.quarkiverse.messaging.outbox.store.sql.LockStatement;
import io.quarkiverse.messaging.outbox.store.sql.NativeKeyLock;
import io.quarkiverse.messaging.outbox.store.sql.OutboxDatabase;

/**
 * Oracle: locked writes take a user lock, {@code DBMS_LOCK.REQUEST}, released at commit or rollback. It needs
 * {@code EXECUTE} on {@code SYS.DBMS_LOCK}. The lock table uses the default {@code for update}.
 */
@Singleton
public class OracleOutboxDatabase implements OutboxDatabase {

    /** The user lock ids: 0 to 1073741823. */
    static final long LOCK_IDS = 1L << 30;

    /** {@code DBMS_LOCK.REQUEST} in exclusive mode on a numeric id derived from the lock key. */
    public static final NativeKeyLock USER_LOCK = new NativeKeyLock() {
        @Override
        public LockStatement lock(long hash) {
            return LockStatement.call(request("dbms_lock.maxwait"), lockId(hash));
        }

        @Override
        public LockStatement tryLock(long hash) {
            return LockStatement.call(request("0"), lockId(hash));
        }

        @Override
        public String description() {
            return "DBMS_LOCK.REQUEST";
        }

        @Override
        public String requirements() {
            return "It needs EXECUTE on SYS.DBMS_LOCK: grant execute on sys.dbms_lock to <the datasource's user>";
        }
    };

    /**
     * {@code DBMS_LOCK.REQUEST} returns 0 when granted and 4 when this session already holds the lock, a second send
     * on the same key in one transaction. Other codes (timeout, deadlock, parameter error, illegal handle) are raised.
     * Not {@code allocate_unique}, which commits the caller's transaction.
     */
    static String request(String timeout) {
        return "declare r integer; "
                + "begin "
                + "r := dbms_lock.request(?, dbms_lock.x_mode, " + timeout + ", true); "
                + "if r not in (0, 4) then "
                + "raise_application_error(-20001, 'The outbox key lock was not granted: dbms_lock.request returned ' || r); "
                + "end if; "
                + "end;";
    }

    /** The lock id of a lock key, in the range of user locks. */
    static int lockId(long hash) {
        return (int) Long.remainderUnsigned(hash, LOCK_IDS);
    }

    @Override
    public Set<String> dbKinds() {
        return Set.of(DatabaseKinds.ORACLE);
    }

    @Override
    public Optional<NativeKeyLock> nativeLock() {
        return Optional.of(USER_LOCK);
    }
}
