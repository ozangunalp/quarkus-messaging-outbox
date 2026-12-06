package io.quarkiverse.messaging.outbox.store.sql;

/** A database's native lock, scoped to the transaction: the database releases it at commit or rollback. */
public interface NativeKeyLock {

    /** Waits for the lock on a lock key; see {@link LockStatement}. */
    LockStatement lock(long hash);

    /** Tries the lock on a lock key without waiting, for the startup check; see {@link LockStatement}. */
    LockStatement tryLock(long hash);

    /** The lock, for the startup log, for example {@code pg_advisory_xact_lock}. */
    String description();

    /**
     * What the lock needs that a database may not grant by default, for the message of a startup that cannot take it,
     * for example {@code It needs EXECUTE on SYS.DBMS_LOCK}. Empty when it needs nothing.
     */
    default String requirements() {
        return "";
    }
}
