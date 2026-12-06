package io.quarkiverse.messaging.outbox.store.sql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Creates, checks and seeds the lock table on a JDBC connection. The table has one row per slot, from 0 to
 * {@link LockKeys#SLOTS} - 1; locking a missing row would lock nothing, so a missing row fails the send.
 * <p>
 * The SQL is public for the stores that can't use JDBC, such as Hibernate Reactive.
 */
public final class KeyLockTable {

    /** Rows inserted per batch when seeding. */
    public static final int BATCH = 512;

    private KeyLockTable() {
    }

    public static String existsSql(String table) {
        return "select slot from " + table + " where 1 = 0";
    }

    public static String countSql(String table) {
        return "select count(*) from " + table + " where slot >= 0 and slot < " + LockKeys.SLOTS;
    }

    public static String slotsSql(String table) {
        return "select slot from " + table + " where slot >= 0 and slot < " + LockKeys.SLOTS;
    }

    public static String insertSql(String table) {
        return "insert into " + table + " (slot) values (?)";
    }

    /** The slots missing from {@code present}, in order. */
    public static List<Integer> missing(Set<Integer> present) {
        List<Integer> missing = new ArrayList<>();
        for (int slot = 0; slot < LockKeys.SLOTS; slot++) {
            if (!present.contains(slot)) {
                missing.add(slot);
            }
        }
        return missing;
    }

    /**
     * Whether the table can be read. Run it on a connection in auto-commit mode: on PostgreSQL, a failed statement
     * spoils the rest of a transaction.
     */
    public static boolean exists(Connection connection, String table) {
        try (Statement statement = connection.createStatement()) {
            statement.executeQuery(existsSql(table)).close();
            return true;
        } catch (SQLException e) {
            return false;
        }
    }

    /** Creates the table, without its rows, in a transaction of its own. */
    public static void create(Connection connection, KeyLock lock) throws SQLException {
        inTransaction(connection, () -> {
            for (String sql : lock.createTable()) {
                try (Statement statement = connection.createStatement()) {
                    statement.execute(sql);
                }
            }
        });
    }

    /**
     * Inserts the missing rows. Another instance seeding at the same time can make an insert fail on the primary key:
     * the batch is rolled back and the rows counted again, once.
     *
     * @throws SQLException when rows are still missing
     */
    public static void seed(Connection connection, String table) throws SQLException {
        if (count(connection, table) == LockKeys.SLOTS) {
            return;
        }
        try {
            inTransaction(connection, () -> insertMissing(connection, table));
        } catch (SQLException e) {
            if (count(connection, table) == LockKeys.SLOTS) {
                return;
            }
            throw e;
        }
        int count = count(connection, table);
        if (count != LockKeys.SLOTS) {
            throw new SQLException("The lock table " + table + " has " + count + " of its " + LockKeys.SLOTS + " rows");
        }
    }

    private static void insertMissing(Connection connection, String table) throws SQLException {
        Set<Integer> present = new HashSet<>();
        try (Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery(slotsSql(table))) {
            while (rs.next()) {
                present.add(rs.getInt(1));
            }
        }
        List<Integer> missing = missing(present);
        try (PreparedStatement insert = connection.prepareStatement(insertSql(table))) {
            for (int i = 0; i < missing.size(); i++) {
                insert.setInt(1, missing.get(i));
                insert.addBatch();
                if ((i + 1) % BATCH == 0 || i == missing.size() - 1) {
                    insert.executeBatch();
                }
            }
        }
    }

    private static int count(Connection connection, String table) throws SQLException {
        try (Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery(countSql(table))) {
            rs.next();
            return rs.getInt(1);
        }
    }

    interface Work {
        void run() throws SQLException;
    }

    static void inTransaction(Connection connection, Work work) throws SQLException {
        boolean autoCommit = connection.getAutoCommit();
        connection.setAutoCommit(false);
        try {
            work.run();
            connection.commit();
        } catch (SQLException | RuntimeException e) {
            connection.rollback();
            throw e;
        } finally {
            connection.setAutoCommit(autoCommit);
        }
    }
}
