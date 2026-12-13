package io.quarkiverse.messaging.outbox.store.mssql;

import java.util.Optional;
import java.util.Set;

import jakarta.inject.Singleton;

import io.quarkiverse.messaging.outbox.store.sql.DatabaseKinds;
import io.quarkiverse.messaging.outbox.store.sql.LockKeys;
import io.quarkiverse.messaging.outbox.store.sql.LockStatement;
import io.quarkiverse.messaging.outbox.store.sql.NativeKeyLock;
import io.quarkiverse.messaging.outbox.store.sql.OutboxDatabase;

/**
 * SQL Server: locked writes take an application lock, {@code sp_getapplock}, owned by the transaction. The lock table
 * uses SQL Server's table hints, since it has no {@code for update}.
 */
@Singleton
public class MssqlOutboxDatabase implements OutboxDatabase {

    /** {@code sp_getapplock} on a resource named after the lock key, released at commit or rollback. */
    public static final NativeKeyLock APPLICATION_LOCK = new NativeKeyLock() {
        @Override
        public LockStatement lock(long hash) {
            return LockStatement.call(getAppLock(-1), resource(hash));
        }

        @Override
        public LockStatement tryLock(long hash) {
            return LockStatement.call(getAppLock(0), resource(hash));
        }

        @Override
        public String description() {
            return "sp_getapplock";
        }
    };

    /**
     * {@code sp_getapplock} returns 0 or 1 when the lock is granted, and a negative code otherwise (timeout, cancel,
     * deadlock victim, error) without raising it: the batch raises it.
     * <p>
     * The lock needs an open transaction. The JDBC driver turns autocommit off with {@code implicit_transactions},
     * where a transaction opens at the first statement that reads a table, which an {@code exec} isn't: the batch reads
     * {@code sys.objects} first when none is open. Not {@code begin transaction}, which in that mode opens two, and the
     * driver's commit would close only one.
     */
    static String getAppLock(int timeout) {
        return "declare @r int; "
                + "if @@trancount = 0 begin declare @x int; select @x = count(*) from sys.objects where 1 = 0; end; "
                + "exec @r = sp_getapplock @Resource = ?, @LockMode = 'Exclusive', @LockOwner = 'Transaction', "
                + "@LockTimeout = " + timeout + "; "
                + "if @r < 0 begin "
                + "declare @m nvarchar(200) = concat('The outbox key lock was not granted: sp_getapplock returned ', @r); "
                + "throw 51000, @m, 1; "
                + "end";
    }

    /** {@code outbox:} and the 16 hex digits of the lock key: resource names compare case-insensitively. */
    static String resource(long hash) {
        return "outbox:" + String.format("%016x", hash);
    }

    @Override
    public Set<String> dbKinds() {
        return Set.of(DatabaseKinds.MSSQL);
    }

    @Override
    public Optional<NativeKeyLock> nativeLock() {
        return Optional.of(APPLICATION_LOCK);
    }

    /** An update lock on the row, held until the transaction ends. */
    @Override
    public LockStatement tableLock(String table, long hash) {
        return new LockStatement("select slot from " + table + " with (updlock, rowlock) where slot = ?",
                LockKeys.slot(hash));
    }

    @Override
    public LockStatement tryTableLock(String table, long hash) {
        return new LockStatement("select slot from " + table + " with (updlock, rowlock, nowait) where slot = ?",
                LockKeys.slot(hash));
    }
}
