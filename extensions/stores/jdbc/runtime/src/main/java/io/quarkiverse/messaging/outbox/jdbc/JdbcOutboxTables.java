package io.quarkiverse.messaging.outbox.jdbc;

/**
 * The names of the outbox tables, from {@code quarkus.messaging-outbox.table-name} and {@code lease-table-name}.
 * They are build-time settings, recorded into a bean by the deployment processor.
 */
public final class JdbcOutboxTables {

    public static final String DEFAULT_RECORD_TABLE = "outbox_record";
    public static final String DEFAULT_LEASE_TABLE = "outbox_lease";

    private final String recordTable;
    private final String leaseTable;

    public JdbcOutboxTables(String recordTable, String leaseTable) {
        this.recordTable = recordTable;
        this.leaseTable = leaseTable;
    }

    public static JdbcOutboxTables defaults() {
        return new JdbcOutboxTables(DEFAULT_RECORD_TABLE, DEFAULT_LEASE_TABLE);
    }

    public String recordTable() {
        return recordTable;
    }

    public String leaseTable() {
        return leaseTable;
    }
}
