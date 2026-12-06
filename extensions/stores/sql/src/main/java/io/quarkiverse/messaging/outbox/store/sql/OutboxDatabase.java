package io.quarkiverse.messaging.outbox.store.sql;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * What one database brings to the SQL stores. Each {@code quarkus-messaging-outbox-store-<db>} module registers one as
 * a CDI bean; a database without a module uses {@link #GENERIC}.
 */
public interface OutboxDatabase {

    /** A database without a module of its own: no native lock, and the lock table in standard SQL. */
    OutboxDatabase GENERIC = Set::<String> of;

    /** The Quarkus {@code db-kind} names of the database, for example {@code postgresql}. */
    Set<String> dbKinds();

    /** The database's native lock, if it has one scoped to the transaction. */
    default Optional<NativeKeyLock> nativeLock() {
        return Optional.empty();
    }

    /** Locks the row of the lock table for a hash. The row is only locked, never updated. */
    default LockStatement tableLock(String table, long hash) {
        return new LockStatement("select slot from " + table + " where slot = ? for update", LockKeys.slot(hash));
    }

    /** Tries {@link #tableLock} without waiting, for the startup check. */
    default LockStatement tryTableLock(String table, long hash) {
        return new LockStatement("select slot from " + table + " where slot = ? for update nowait",
                LockKeys.slot(hash));
    }

    /** The statements creating the lock table, without its rows. */
    default List<String> createLockTable(String table) {
        return List.of("create table " + table + " (slot integer not null, primary key (slot))");
    }
}
