package io.quarkiverse.messaging.outbox.jdbc;

import java.nio.ByteBuffer;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

/**
 * What differs between the databases the JDBC store supports. The SQL text is the same on all of them; the
 * dialects bind and read the values the way Hibernate ORM stores them, so that a row written by one store can be
 * relayed by another.
 */
public enum JdbcDialect {

    /** {@code uuid} and {@code timestamp with time zone} columns. */
    POSTGRESQL("PostgreSQL", "postgresql") {
        @Override
        public void setUuid(PreparedStatement statement, int index, UUID value) throws SQLException {
            statement.setObject(index, value);
        }

        @Override
        public UUID getUuid(ResultSet resultSet, String column) throws SQLException {
            return resultSet.getObject(column, UUID.class);
        }

        @Override
        public void setInstant(PreparedStatement statement, int index, Instant value) throws SQLException {
            if (value == null) {
                statement.setNull(index, Types.TIMESTAMP_WITH_TIMEZONE);
            } else {
                statement.setObject(index, value.atOffset(ZoneOffset.UTC));
            }
        }

        @Override
        public Instant getInstant(ResultSet resultSet, String column) throws SQLException {
            OffsetDateTime value = resultSet.getObject(column, OffsetDateTime.class);
            return value == null ? null : value.toInstant();
        }
    },

    /**
     * {@code binary(16)} and {@code datetime(6)} columns. Hibernate ORM writes a UUID as its most and then least
     * significant halves, big-endian, and an {@code Instant} as its UTC date and time.
     */
    MYSQL("MySQL", "mysql") {
        @Override
        public void setUuid(PreparedStatement statement, int index, UUID value) throws SQLException {
            if (value == null) {
                statement.setNull(index, Types.BINARY);
                return;
            }
            statement.setBytes(index, ByteBuffer.allocate(16)
                    .putLong(value.getMostSignificantBits())
                    .putLong(value.getLeastSignificantBits())
                    .array());
        }

        @Override
        public UUID getUuid(ResultSet resultSet, String column) throws SQLException {
            byte[] bytes = resultSet.getBytes(column);
            if (bytes == null) {
                return null;
            }
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            return new UUID(buffer.getLong(), buffer.getLong());
        }

        @Override
        public void setInstant(PreparedStatement statement, int index, Instant value) throws SQLException {
            if (value == null) {
                statement.setNull(index, Types.TIMESTAMP);
            } else {
                // A LocalDateTime is sent as it is, whatever the driver's time zone settings.
                statement.setObject(index, LocalDateTime.ofInstant(value, ZoneOffset.UTC));
            }
        }

        @Override
        public Instant getInstant(ResultSet resultSet, String column) throws SQLException {
            LocalDateTime value = resultSet.getObject(column, LocalDateTime.class);
            return value == null ? null : value.toInstant(ZoneOffset.UTC);
        }
    };

    private final String productName;
    private final String dbKind;

    JdbcDialect(String productName, String dbKind) {
        this.productName = productName;
        this.dbKind = dbKind;
    }

    /** The name the driver reports in {@code DatabaseMetaData.getDatabaseProductName()}. */
    public String productName() {
        return productName;
    }

    /** The Quarkus {@code db-kind}, which also names the DDL script. */
    public String dbKind() {
        return dbKind;
    }

    /** The class path location of the documented DDL for this database. */
    public String ddlResource() {
        return "META-INF/quarkus-messaging-outbox/jdbc/" + dbKind + ".sql";
    }

    /** The dialect of a database product, as the driver names it. */
    public static Optional<JdbcDialect> forProduct(String productName) {
        for (JdbcDialect dialect : values()) {
            if (dialect.productName.equalsIgnoreCase(productName)) {
                return Optional.of(dialect);
            }
        }
        return Optional.empty();
    }

    public abstract void setUuid(PreparedStatement statement, int index, UUID value) throws SQLException;

    public abstract UUID getUuid(ResultSet resultSet, String column) throws SQLException;

    public abstract void setInstant(PreparedStatement statement, int index, Instant value) throws SQLException;

    public abstract Instant getInstant(ResultSet resultSet, String column) throws SQLException;
}
