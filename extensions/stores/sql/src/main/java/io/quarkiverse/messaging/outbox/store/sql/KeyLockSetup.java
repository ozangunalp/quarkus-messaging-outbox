package io.quarkiverse.messaging.outbox.store.sql;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * What a store factory does at startup for a lock, on JDBC connections: create and seed the lock table when the lock
 * uses it, then check that the lock excludes. Run it once per datasource and lock, outside any transaction of the
 * caller.
 */
public final class KeyLockSetup {

    /** Opens a connection outside any transaction, in auto-commit mode. */
    @FunctionalInterface
    public interface Connections {
        Connection open() throws SQLException;
    }

    private KeyLockSetup() {
    }

    /**
     * @param where the datasource or persistence unit, for messages, for example {@code datasource '<default>'}
     * @param createTable create the lock table when it's missing
     * @param createHint how to have the table created, for the message when it's missing
     * @param verify run {@link KeyLockProbe}
     * @throws IllegalStateException when the table is missing or incomplete, or the lock doesn't exclude
     */
    public static void prepare(Connections connections, KeyLock lock, String channel, String where,
            boolean createTable, String createHint, boolean verify) {
        try {
            if (!lock.isNative()) {
                prepareTable(connections, lock, channel, where, createTable, createHint);
            }
            if (verify) {
                verify(connections, lock, channel, where);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot prepare the locked writes of channel '" + channel + "' on " + where
                    + ": " + e.getMessage(), e);
        }
    }

    private static void prepareTable(Connections connections, KeyLock lock, String channel, String where,
            boolean createTable, String createHint) throws SQLException {
        String table = lock.table();
        try (Connection connection = connections.open()) {
            if (!KeyLockTable.exists(connection, table)) {
                if (!createTable) {
                    throw new IllegalStateException("The lock table " + table + " of locked writes is missing on "
                            + where + ", used by channel '" + channel + "'. Create it and its " + LockKeys.SLOTS
                            + " rows with the script in the documentation (Locked writes), or " + createHint);
                }
                try {
                    KeyLockTable.create(connection, lock);
                } catch (SQLException e) {
                    // Another instance starting at the same time may have created it first.
                    if (!KeyLockTable.exists(connection, table)) {
                        throw e;
                    }
                }
            }
            try {
                KeyLockTable.seed(connection, table);
            } catch (SQLException e) {
                throw new IllegalStateException("The lock table " + table + " on " + where + ", used by channel '"
                        + channel + "', is missing rows, and they cannot be inserted: " + e.getMessage()
                        + ". Insert them with the script in the documentation (Locked writes)", e);
            }
        }
    }

    private static void verify(Connections connections, KeyLock lock, String channel, String where)
            throws SQLException {
        boolean excludes;
        try (Connection a = connections.open(); Connection b = connections.open()) {
            try {
                excludes = KeyLockProbe.excludes(a, b, lock);
            } catch (SQLException e) {
                throw new IllegalStateException("Channel '" + channel + "' cannot take " + lock.description()
                        + " on " + where + ": " + e.getMessage() + lock.requirements(), e);
            }
        }
        if (!excludes) {
            throw new IllegalStateException("The lock of channel '" + channel + "', " + lock.description()
                    + ", does not exclude on " + where + ": a second connection took it while the first held it."
                    + " A proxy may not pass it through, or the database may accept it without locking. Set"
                    + " outbox.locked-write.lock=table, or quarkus.messaging-outbox.locked-write.verify=false if the"
                    + " check itself cannot run there");
        }
    }
}
