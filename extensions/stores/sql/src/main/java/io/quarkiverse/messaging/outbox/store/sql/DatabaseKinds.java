package io.quarkiverse.messaging.outbox.store.sql;

import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Database names: the Quarkus {@code db-kind} of a JDBC product name, and the modules of each database. */
public final class DatabaseKinds {

    public static final String POSTGRESQL = "postgresql";
    public static final String MYSQL = "mysql";
    public static final String MARIADB = "mariadb";
    public static final String MSSQL = "mssql";
    public static final String ORACLE = "oracle";
    public static final String DB2 = "db2";
    public static final String H2 = "h2";

    /** The database modules, by {@code db-kind}. */
    private static final Map<String, String> MODULES = Map.of(
            POSTGRESQL, "quarkus-messaging-outbox-store-postgresql",
            MYSQL, "quarkus-messaging-outbox-store-mysql",
            MSSQL, "quarkus-messaging-outbox-store-mssql",
            ORACLE, "quarkus-messaging-outbox-store-oracle");

    /** The databases whose module brings a native lock. */
    private static final Set<String> NATIVE_LOCKS = Set.of(POSTGRESQL, MSSQL, ORACLE);

    private static final Map<String, String> NAMES = Map.of(
            POSTGRESQL, "PostgreSQL", MYSQL, "MySQL", MARIADB, "MariaDB", MSSQL, "SQL Server", ORACLE, "Oracle",
            DB2, "Db2", H2, "H2");

    private DatabaseKinds() {
    }

    /** The {@code db-kind} of a {@code DatabaseMetaData.getDatabaseProductName()}, lower-cased when unknown. */
    public static String fromProductName(String product) {
        String lower = product == null ? "" : product.toLowerCase(Locale.ROOT);
        if (lower.contains("postgresql")) {
            return POSTGRESQL;
        }
        if (lower.contains("mariadb")) {
            return MARIADB;
        }
        if (lower.contains("mysql")) {
            return MYSQL;
        }
        if (lower.contains("microsoft sql server")) {
            return MSSQL;
        }
        if (lower.contains("oracle")) {
            return ORACLE;
        }
        if (lower.startsWith("db2")) {
            return DB2;
        }
        if (lower.equals("h2")) {
            return H2;
        }
        return lower;
    }

    /** The canonical {@code db-kind} of a {@code quarkus.datasource.db-kind} value, which accepts aliases. */
    public static String fromDbKind(String dbKind) {
        String lower = dbKind.toLowerCase(Locale.ROOT);
        return switch (lower) {
            case "postgres", "pg", "pgsql", "postgresql" -> POSTGRESQL;
            case "mssql", "sqlserver", "microsoft-sql-server", "microsoftsqlserver" -> MSSQL;
            default -> lower;
        };
    }

    /** The artifact of the database's module, if there is one. */
    public static Optional<String> module(String dbKind) {
        return Optional.ofNullable(MODULES.get(dbKind));
    }

    /** Whether the database's module brings a native lock. */
    public static boolean hasNativeLock(String dbKind) {
        return NATIVE_LOCKS.contains(dbKind);
    }

    /** The database's name, for messages. */
    public static String displayName(String dbKind) {
        return NAMES.getOrDefault(dbKind, dbKind);
    }
}
