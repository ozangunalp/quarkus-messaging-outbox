package io.quarkiverse.messaging.outbox.jdbc;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Checks that the outbox tables exist with every column the store uses, and creates them on request. */
final class JdbcOutboxSchema {

    private static final String LEASE_COLUMNS = "channel, owner, expires_at";

    private JdbcOutboxSchema() {
    }

    /** Fails with the database's error when a table or a column is missing. */
    static void check(Connection connection, JdbcOutboxTables tables) throws SQLException {
        probe(connection, "select " + JdbcOutboxStore.COLUMNS + " from " + tables.recordTable() + " where 1 = 0");
        probe(connection, "select " + LEASE_COLUMNS + " from " + tables.leaseTable() + " where 1 = 0");
    }

    /** Whether the record table can be read. */
    static boolean recordTableExists(Connection connection, JdbcOutboxTables tables) {
        try {
            probe(connection, "select seq from " + tables.recordTable() + " where 1 = 0");
            return true;
        } catch (SQLException e) {
            return false;
        }
    }

    /** Runs the documented DDL for the database, with the configured table names. */
    static void create(Connection connection, JdbcDialect dialect, JdbcOutboxTables tables) throws SQLException {
        for (String statement : statements(dialect, tables)) {
            try (Statement s = connection.createStatement()) {
                s.execute(statement);
            }
        }
    }

    /** The statements of the documented DDL, comments removed, with the configured table names. */
    static List<String> statements(JdbcDialect dialect, JdbcOutboxTables tables) {
        String script = rename(withoutComments(read(dialect.ddlResource())), tables);
        List<String> statements = new ArrayList<>();
        for (String statement : script.split(";")) {
            String trimmed = statement.strip();
            if (!trimmed.isEmpty()) {
                statements.add(trimmed);
            }
        }
        return statements;
    }

    /**
     * Applies the table names. The index and constraint names follow the table name, as the Hibernate stores name
     * them, since some databases want them unique per schema.
     */
    static String rename(String script, JdbcOutboxTables tables) {
        String record = tables.recordTable();
        String lease = tables.leaseTable();
        String renamed = script;
        if (!JdbcOutboxTables.DEFAULT_RECORD_TABLE.equals(record)) {
            renamed = renamed.replace("idx_outbox_claim", "idx_" + record + "_claim")
                    .replace("uk_outbox_record_outbox_id", "uk_" + record + "_outbox_id")
                    .replaceAll("\\boutbox_record\\b", Matcher.quoteReplacement(record));
        }
        if (!JdbcOutboxTables.DEFAULT_LEASE_TABLE.equals(lease)) {
            renamed = renamed.replaceAll("\\boutbox_lease\\b", Matcher.quoteReplacement(lease));
        }
        return renamed;
    }

    private static final Pattern COMMENT = Pattern.compile("--[^\\n]*");

    static String withoutComments(String script) {
        return COMMENT.matcher(script).replaceAll("");
    }

    private static void probe(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.executeQuery(sql).close();
        }
    }

    private static String read(String resource) {
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        if (loader == null) {
            loader = JdbcOutboxSchema.class.getClassLoader();
        }
        try (InputStream in = loader.getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("Missing resource " + resource);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read " + resource, e);
        }
    }
}
