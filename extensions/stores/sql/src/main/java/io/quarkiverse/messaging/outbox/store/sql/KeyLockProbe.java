package io.quarkiverse.messaging.outbox.store.sql;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * The startup check of a lock: connection A takes it on {@link LockKeys#PROBE}, and connection B, trying the same key
 * without waiting, must be refused. It catches a lock that the database accepts without excluding: a proxy that
 * drops advisory functions, or a compatible database whose lock functions don't lock.
 */
public final class KeyLockProbe {

    private KeyLockProbe() {
    }

    /**
     * Runs the check on two JDBC connections outside any other transaction, and rolls both back.
     *
     * @return whether B was refused
     * @throws SQLException when A cannot take the lock: a missing privilege, table or row
     */
    public static boolean excludes(Connection a, Connection b, KeyLock lock) throws SQLException {
        boolean autoCommitA = a.getAutoCommit();
        boolean autoCommitB = b.getAutoCommit();
        a.setAutoCommit(false);
        b.setAutoCommit(false);
        try {
            lock.lock(a, LockKeys.PROBE);
            LockStatement tryLock = lock.tryLock(LockKeys.PROBE);
            if (tryLock.call()) {
                try {
                    KeyLock.call(b, tryLock);
                    return false;
                } catch (SQLException refused) {
                    return true;
                }
            }
            try (ResultSet rs = KeyLock.query(b, tryLock)) {
                return !granted(rs.next() ? rs.getObject(1) : null);
            } catch (SQLException refused) {
                // Lock not available (NOWAIT), or a lock timeout: refused.
                return true;
            }
        } finally {
            try {
                b.rollback();
            } finally {
                a.rollback();
                a.setAutoCommit(autoCommitA);
                b.setAutoCommit(autoCommitB);
            }
        }
    }

    /**
     * Whether a try statement's answer means granted.
     *
     * @param firstColumn the first column of its row, {@code null} when it returned no row, which means refused
     */
    public static boolean granted(Object firstColumn) {
        if (firstColumn instanceof Boolean granted) {
            return granted;
        }
        if (firstColumn instanceof Number number) {
            // A slot number of the lock table, or 1 for granted and 0 for refused: only the try forms that answer
            // with a flag return 0, and slot 0 is never the probe's slot.
            return number.longValue() != 0 || LockKeys.slot(LockKeys.PROBE) == 0;
        }
        return firstColumn != null;
    }
}
