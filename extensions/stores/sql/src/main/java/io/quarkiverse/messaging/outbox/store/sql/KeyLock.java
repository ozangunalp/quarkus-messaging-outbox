package io.quarkiverse.messaging.outbox.store.sql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;

/**
 * The lock of a channel's locked writes: the database's native lock, or the lock table. Chosen once, at startup, by
 * {@link #choose}.
 */
public final class KeyLock {

    public static final String AUTO = "auto";
    public static final String NATIVE = "native";
    public static final String TABLE = "table";

    private final String dbKind;
    private final OutboxDatabase database;
    private final NativeKeyLock nativeLock;
    private final String table;
    private final String warning;

    private KeyLock(String dbKind, OutboxDatabase database, NativeKeyLock nativeLock, String table, String warning) {
        this.dbKind = dbKind;
        this.database = database;
        this.nativeLock = nativeLock;
        this.table = table;
        this.warning = warning;
    }

    /**
     * Chooses the lock of a channel.
     *
     * @param setting {@code outbox.locked-write.lock}: {@code auto}, {@code native} or {@code table}
     * @param dbKind the Quarkus {@code db-kind} of the channel's database
     * @param installed the {@link OutboxDatabase} beans of the installed database modules
     * @param table the name of the lock table
     * @throws IllegalStateException with {@code native}, when the database has no native lock, or its module isn't
     *         installed
     */
    public static KeyLock choose(String channel, String setting, String dbKind, Iterable<OutboxDatabase> installed,
            String table) {
        OutboxDatabase database = OutboxDatabase.GENERIC;
        for (OutboxDatabase candidate : installed) {
            if (candidate.dbKinds().contains(dbKind)) {
                database = candidate;
                break;
            }
        }
        NativeKeyLock nativeLock = database.nativeLock().orElse(null);
        String name = DatabaseKinds.displayName(dbKind);
        switch (setting) {
            case TABLE:
                return new KeyLock(dbKind, database, null, table, null);
            case NATIVE:
                if (nativeLock != null) {
                    return new KeyLock(dbKind, database, nativeLock, table, null);
                }
                if (DatabaseKinds.hasNativeLock(dbKind)) {
                    throw new IllegalStateException("Channel '" + channel + "' sets outbox.locked-write.lock=native on "
                            + name + ", but " + DatabaseKinds.module(dbKind).orElseThrow()
                            + " is not installed. Add it, or use table or auto");
                }
                throw new IllegalStateException("Channel '" + channel + "' sets outbox.locked-write.lock=native, but "
                        + name + " has no native lock scoped to a transaction. Use table or auto");
            case AUTO:
                if (nativeLock != null) {
                    return new KeyLock(dbKind, database, nativeLock, table, null);
                }
                String warning = DatabaseKinds.hasNativeLock(dbKind)
                        ? "Channel '" + channel + "' uses the lock table " + table + " for locked writes on " + name
                                + ": add " + DatabaseKinds.module(dbKind).orElseThrow() + " to use " + name
                                + "'s native lock, or set outbox.locked-write.lock=table"
                        : null;
                return new KeyLock(dbKind, database, null, table, warning);
            default:
                throw new IllegalArgumentException("Invalid value '" + setting
                        + "' for outbox.locked-write.lock. Allowed values: auto, native, table");
        }
    }

    /** Whether this is the database's native lock rather than the lock table. */
    public boolean isNative() {
        return nativeLock != null;
    }

    public String dbKind() {
        return dbKind;
    }

    /** The name of the lock table. */
    public String table() {
        return table;
    }

    /** The lock, for the startup log. */
    public String description() {
        return nativeLock != null ? nativeLock.description() : "the lock table " + table;
    }

    /**
     * Why the lock may not be taken, for a startup that cannot take it: the native lock's
     * {@linkplain NativeKeyLock#requirements() requirements}, prefixed with {@code ". "}, or an empty string.
     */
    public String requirements() {
        return nativeLock == null || nativeLock.requirements().isEmpty() ? "" : ". " + nativeLock.requirements();
    }

    /** Why {@code auto} fell back to the lock table on a database with a native lock, to log at startup. */
    public Optional<String> warning() {
        return Optional.ofNullable(warning);
    }

    /** Waits for the lock on a lock key; see {@link LockStatement}. */
    public LockStatement lock(long hash) {
        return nativeLock != null ? nativeLock.lock(hash) : database.tableLock(table, hash);
    }

    /** Tries the lock without waiting, for the startup check; see {@link LockStatement}. */
    public LockStatement tryLock(long hash) {
        return nativeLock != null ? nativeLock.tryLock(hash) : database.tryTableLock(table, hash);
    }

    /** The statements creating the lock table, without its rows. */
    public List<String> createTable() {
        return database.createLockTable(table);
    }

    /** The failure of a lock statement that returned no row. */
    public String notGranted(long hash) {
        return nativeLock != null
                ? "The " + nativeLock.description() + " lock was not granted"
                : "The lock table " + table + " has no slot " + LockKeys.slot(hash)
                        + ": create it and its " + LockKeys.SLOTS + " rows as the documentation describes";
    }

    /** Takes the lock on a JDBC connection, in its current transaction. */
    public void lock(Connection connection, long hash) throws SQLException {
        LockStatement statement = lock(hash);
        if (statement.call()) {
            call(connection, statement);
            return;
        }
        try (ResultSet rs = query(connection, statement)) {
            if (!rs.next()) {
                throw new SQLException(notGranted(hash));
            }
        }
    }

    /** Runs a query on a JDBC connection. The caller closes the result set, which closes the statement. */
    static ResultSet query(Connection connection, LockStatement statement) throws SQLException {
        PreparedStatement prepared = prepare(connection, statement);
        try {
            prepared.closeOnCompletion();
            return prepared.executeQuery();
        } catch (SQLException | RuntimeException e) {
            prepared.close();
            throw e;
        }
    }

    /** Runs a call on a JDBC connection: it fails when the lock isn't granted. */
    static void call(Connection connection, LockStatement statement) throws SQLException {
        try (PreparedStatement prepared = prepare(connection, statement)) {
            prepared.execute();
        }
    }

    private static PreparedStatement prepare(Connection connection, LockStatement statement) throws SQLException {
        PreparedStatement prepared = connection.prepareStatement(statement.sql());
        try {
            List<Object> parameters = statement.parameters();
            for (int i = 0; i < parameters.size(); i++) {
                prepared.setObject(i + 1, parameters.get(i));
            }
            return prepared;
        } catch (SQLException | RuntimeException e) {
            prepared.close();
            throw e;
        }
    }

    @Override
    public String toString() {
        return description();
    }
}
