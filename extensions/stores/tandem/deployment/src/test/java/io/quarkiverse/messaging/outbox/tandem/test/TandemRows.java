package io.quarkiverse.messaging.outbox.tandem.test;

import static org.junit.jupiter.api.Assertions.fail;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import io.agroal.api.AgroalDataSource;
import io.quarkus.test.QuarkusExtensionTest;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** Reads and clears {@code tandem_outbox}, outside any transaction. */
@ApplicationScoped
public class TandemRows {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Inject
    AgroalDataSource dataSource;

    /** The configuration every Tandem test shares: Dev Services PostgreSQL, and Tandem's schema applied by Flyway. */
    static QuarkusExtensionTest extensionTest(Class<?>... classes) {
        return new QuarkusExtensionTest()
                .withApplicationRoot(jar -> jar.addClasses(TandemRows.class)
                        .addClasses(classes)
                        .addAsResource("db/tandem/V1__tandem_baseline.sql")
                        .addAsResource("db/tandem/V2__tandem_bucket_count.sql"))
                .overrideConfigKey("quarkus.datasource.db-kind", "postgresql")
                .overrideConfigKey("quarkus.flyway.migrate-at-start", "true")
                .overrideConfigKey("quarkus.flyway.baseline-on-migrate", "true")
                .overrideConfigKey("quarkus.flyway.clean-at-start", "true")
                .overrideConfigKey("quarkus.flyway.locations", "db/tandem")
                .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create");
    }

    /** Asserts that startup failed with a root cause whose message contains every fragment. */
    static Consumer<Throwable> startupFailsWith(String... fragments) {
        return t -> {
            Throwable root = t;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            String message = String.valueOf(root.getMessage());
            for (String fragment : fragments) {
                if (!message.contains(fragment)) {
                    fail("Expected a startup failure mentioning '" + fragment + "', got: " + root);
                }
            }
        };
    }

    public record Row(long id, String aggregateId, String aggregateType, String type, int bucket, Long seq,
            JsonNode payload, Map<String, String> headers, String correlationId, int status) {
    }

    public void clear() {
        update("DELETE FROM tandem_outbox");
    }

    public List<Row> all() {
        return query("SELECT * FROM tandem_outbox ORDER BY id");
    }

    public List<Row> byAggregateType(String aggregateType) {
        List<Row> rows = new ArrayList<>();
        for (Row row : all()) {
            if (row.aggregateType().equals(aggregateType)) {
                rows.add(row);
            }
        }
        return rows;
    }

    public long count(String sql) {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet result = statement.executeQuery()) {
            result.next();
            return result.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    public void update(String sql) {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private List<Row> query(String sql) {
        List<Row> rows = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet result = statement.executeQuery()) {
            while (result.next()) {
                long seqValue = result.getLong("seq");
                Long seq = result.wasNull() ? null : seqValue;
                String headers = result.getString("headers");
                rows.add(new Row(result.getLong("id"), result.getString("aggregate_id"),
                        result.getString("aggregate_type"), result.getString("type"), result.getInt("bucket"),
                        seq,
                        JSON.readTree(result.getString("payload")),
                        headers == null ? Map.of() : JSON.readValue(headers, new TypeReference<Map<String, String>>() {
                        }),
                        result.getString("correlation_id"), result.getInt("status")));
            }
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        return rows;
    }
}
