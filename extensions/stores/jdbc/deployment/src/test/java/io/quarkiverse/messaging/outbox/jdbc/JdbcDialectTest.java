package io.quarkiverse.messaging.outbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** The database lookup, the refusal of other databases, and the renaming of the DDL. No database needed. */
class JdbcDialectTest {

    @Test
    void theDriverProductNamesSelectTheDialects() {
        assertThat(JdbcDialect.forProduct("PostgreSQL")).contains(JdbcDialect.POSTGRESQL);
        assertThat(JdbcDialect.forProduct("MySQL")).contains(JdbcDialect.MYSQL);
        assertThat(JdbcDialect.forProduct("MariaDB")).isEmpty();
        assertThat(JdbcDialect.forProduct("Oracle")).isEmpty();
    }

    @Test
    void anotherDatabaseIsRefusedWithTheWayOut() {
        assertThat(JdbcOutboxStoreFactory.unsupported("Oracle", "<default>", "orders").getMessage())
                .contains("supports PostgreSQL and MySQL", "'<default>'", "'orders'", "is Oracle",
                        "Use the Hibernate ORM store");
    }

    @Test
    void theDefaultTableNamesLeaveTheScriptAsItIs() {
        assertThat(JdbcOutboxSchema.statements(JdbcDialect.POSTGRESQL, JdbcOutboxTables.defaults()))
                .hasSize(3)
                .anySatisfy(s -> assertThat(s).startsWith("create table outbox_record"))
                .anySatisfy(s -> assertThat(s).startsWith("create index idx_outbox_claim on outbox_record"))
                .anySatisfy(s -> assertThat(s).startsWith("create table outbox_lease"));
    }

    @Test
    void renamedTablesRenameTheIndexAndTheConstraint() {
        String script = String.join(";\n", JdbcOutboxSchema.statements(JdbcDialect.MYSQL,
                new JdbcOutboxTables("orders_outbox", "orders_lease")));

        assertThat(script)
                .contains("create table orders_outbox (", "create table orders_lease (",
                        "create index idx_orders_outbox_claim on orders_outbox",
                        "constraint uk_orders_outbox_outbox_id unique")
                .doesNotContain("outbox_record", "outbox_lease", "idx_outbox_claim");
    }
}
