package io.quarkiverse.messaging.outbox.store.postgresql;

import java.util.Optional;
import java.util.Set;

import jakarta.inject.Singleton;

import io.quarkiverse.messaging.outbox.store.sql.DatabaseKinds;
import io.quarkiverse.messaging.outbox.store.sql.LockStatement;
import io.quarkiverse.messaging.outbox.store.sql.NativeKeyLock;
import io.quarkiverse.messaging.outbox.store.sql.OutboxDatabase;

/**
 * PostgreSQL: locked writes take {@code pg_advisory_xact_lock(int, int)}, held until the transaction ends. The two-int
 * form has a key space of its own, apart from the single-{@code bigint} form most applications and Tandem use.
 */
@Singleton
public class PostgresqlOutboxDatabase implements OutboxDatabase {

    /** {@code pg_advisory_xact_lock} with the lock key split in two ints. */
    public static final NativeKeyLock ADVISORY_LOCK = new NativeKeyLock() {
        @Override
        public LockStatement lock(long hash) {
            // In the FROM clause, so that the row has a column Hibernate Reactive can read: the function is void.
            return new LockStatement("select 1 from pg_advisory_xact_lock(?, ?)", high(hash), low(hash));
        }

        @Override
        public LockStatement tryLock(long hash) {
            return new LockStatement("select pg_try_advisory_xact_lock(?, ?)", high(hash), low(hash));
        }

        @Override
        public String description() {
            return "pg_advisory_xact_lock";
        }
    };

    @Override
    public Set<String> dbKinds() {
        return Set.of(DatabaseKinds.POSTGRESQL);
    }

    @Override
    public Optional<NativeKeyLock> nativeLock() {
        return Optional.of(ADVISORY_LOCK);
    }

    static int high(long hash) {
        return (int) (hash >>> 32);
    }

    static int low(long hash) {
        return (int) hash;
    }
}
