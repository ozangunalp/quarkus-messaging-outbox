package io.quarkiverse.messaging.outbox.store.sql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;

class KeyLockTest {

    static final NativeKeyLock ADVISORY = new NativeKeyLock() {
        @Override
        public LockStatement lock(long hash) {
            return new LockStatement("select 1 from pg_advisory_xact_lock(?, ?)", (int) (hash >>> 32), (int) hash);
        }

        @Override
        public LockStatement tryLock(long hash) {
            return new LockStatement("select pg_try_advisory_xact_lock(?, ?)", (int) (hash >>> 32), (int) hash);
        }

        @Override
        public String description() {
            return "pg_advisory_xact_lock";
        }
    };

    static final OutboxDatabase POSTGRESQL = new OutboxDatabase() {
        @Override
        public Set<String> dbKinds() {
            return Set.of("postgresql");
        }

        @Override
        public Optional<NativeKeyLock> nativeLock() {
            return Optional.of(ADVISORY);
        }
    };

    static final OutboxDatabase MYSQL = () -> Set.of("mysql");

    @Test
    void autoPicksTheNativeLockWhenItsModuleIsInstalled() {
        KeyLock lock = KeyLock.choose("orders", "auto", "postgresql", List.of(MYSQL, POSTGRESQL), "outbox_key_lock");
        assertThat(lock.isNative()).isTrue();
        assertThat(lock.description()).isEqualTo("pg_advisory_xact_lock");
        assertThat(lock.warning()).isEmpty();
        assertThat(lock.lock(LockKeys.PROBE).parameters()).containsExactly(0x19e8db70, 0x396dae27);
    }

    @Test
    void autoFallsBackToTheTableAndWarnsWhenTheModuleIsMissing() {
        KeyLock lock = KeyLock.choose("orders", "auto", "postgresql", List.of(MYSQL), "outbox_key_lock");
        assertThat(lock.isNative()).isFalse();
        assertThat(lock.warning()).hasValueSatisfying(w -> assertThat(w)
                .contains("'orders'", "quarkus-messaging-outbox-store-postgresql", "outbox.locked-write.lock=table"));
    }

    @Test
    void autoUsesTheTableWithoutWarningOnDatabasesWithoutNativeLock() {
        KeyLock mysql = KeyLock.choose("orders", "auto", "mysql", List.of(MYSQL), "locks");
        assertThat(mysql.isNative()).isFalse();
        assertThat(mysql.warning()).isEmpty();
        assertThat(mysql.lock(LockKeys.hash("orders", "k-1")).sql())
                .isEqualTo("select slot from locks where slot = ? for update");
        assertThat(mysql.lock(LockKeys.hash("orders", "k-1")).parameters()).containsExactly(3763);
        assertThat(mysql.tryLock(1).sql()).endsWith("for update nowait");

        KeyLock unknown = KeyLock.choose("orders", "auto", "db2", List.of(), "locks");
        assertThat(unknown.requirements()).isEmpty();
        assertThat(unknown.isNative()).isFalse();
        assertThat(unknown.warning()).isEmpty();
        assertThat(unknown.createTable()).containsExactly(
                "create table locks (slot integer not null, primary key (slot))");
    }

    @Test
    void tableIsAlwaysTheTable() {
        KeyLock lock = KeyLock.choose("orders", "table", "postgresql", List.of(POSTGRESQL), "outbox_key_lock");
        assertThat(lock.isNative()).isFalse();
        assertThat(lock.description()).isEqualTo("the lock table outbox_key_lock");
    }

    @Test
    void nativeIsRefusedWithoutANativeLock() {
        assertThatThrownBy(() -> KeyLock.choose("orders", "native", "mysql", List.of(MYSQL), "t"))
                .hasMessage("Channel 'orders' sets outbox.locked-write.lock=native, but MySQL has no native lock"
                        + " scoped to a transaction. Use table or auto");
        assertThatThrownBy(() -> KeyLock.choose("orders", "native", "postgresql", List.of(), "t"))
                .hasMessage("Channel 'orders' sets outbox.locked-write.lock=native on PostgreSQL, but"
                        + " quarkus-messaging-outbox-store-postgresql is not installed. Add it, or use table or auto");
        assertThat(KeyLock.choose("orders", "native", "postgresql", List.of(POSTGRESQL), "t").isNative()).isTrue();
    }

    @Test
    void productNames() {
        assertThat(DatabaseKinds.fromProductName("PostgreSQL")).isEqualTo("postgresql");
        assertThat(DatabaseKinds.fromProductName("MySQL")).isEqualTo("mysql");
        assertThat(DatabaseKinds.fromProductName("MariaDB")).isEqualTo("mariadb");
        assertThat(DatabaseKinds.fromProductName("Microsoft SQL Server")).isEqualTo("mssql");
        assertThat(DatabaseKinds.fromProductName("Oracle")).isEqualTo("oracle");
        assertThat(DatabaseKinds.fromProductName("DB2/LINUXX8664")).isEqualTo("db2");
        assertThat(DatabaseKinds.fromProductName("H2")).isEqualTo("h2");
        assertThat(DatabaseKinds.fromDbKind("postgresql")).isEqualTo("postgresql");
        assertThat(DatabaseKinds.fromDbKind("pgsql")).isEqualTo("postgresql");
        assertThat(DatabaseKinds.fromDbKind("MySQL")).isEqualTo("mysql");
        assertThat(DatabaseKinds.fromDbKind("sqlserver")).isEqualTo("mssql");
    }

    @Test
    void sqlServerAndOracleHaveNativeLocksInTheirModules() {
        KeyLock mssql = KeyLock.choose("orders", "auto", "mssql", List.of(POSTGRESQL), "outbox_key_lock");
        assertThat(mssql.isNative()).isFalse();
        assertThat(mssql.warning()).hasValueSatisfying(w -> assertThat(w).contains("quarkus-messaging-outbox-store-mssql"));
        assertThatThrownBy(() -> KeyLock.choose("orders", "native", "oracle", List.of(), "t"))
                .hasMessageContaining("quarkus-messaging-outbox-store-oracle is not installed");
    }

    @Test
    void callsAreRunWithExecute() {
        assertThat(new LockStatement("select 1").call()).isFalse();
        LockStatement call = LockStatement.call("begin x(?); end;", 7);
        assertThat(call.call()).isTrue();
        assertThat(call.parameters()).containsExactly(7);
        assertThat(call.numberedSql()).isEqualTo("begin x(?1); end;");
    }

    @Test
    void tryAnswers() {
        assertThat(KeyLockProbe.granted(true)).isTrue();
        assertThat(KeyLockProbe.granted(false)).isFalse();
        assertThat(KeyLockProbe.granted(null)).isFalse();
        assertThat(KeyLockProbe.granted(3623)).isTrue();
        assertThat(KeyLockProbe.granted(0)).isFalse();
    }

    @Test
    void missingSlots() {
        assertThat(KeyLockTable.missing(Set.of())).hasSize(4096).startsWith(0, 1).endsWith(4095);
        assertThat(KeyLockTable.missing(Set.of(0, 4095))).hasSize(4094).startsWith(1).endsWith(4094);
    }
}
