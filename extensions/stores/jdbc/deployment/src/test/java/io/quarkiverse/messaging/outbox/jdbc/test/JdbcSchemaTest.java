package io.quarkiverse.messaging.outbox.jdbc.test;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.messaging.outbox.jdbc.JdbcOutboxStore;
import io.quarkiverse.messaging.outbox.spi.ClaimRequest;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkus.test.QuarkusExtensionTest;

/**
 * The DDL published in the documentation creates the schema the JDBC store checks at startup, and the copy of it
 * in the runtime jar, which {@code create-tables} runs, is the same script.
 * <p>
 * Flyway runs the documented script, without {@code create-tables}. The test then writes, claims, retries and
 * parks records, and takes the channel lease.
 */
public class JdbcSchemaTest {

    /** The database the tests run on. The MySQL test module sets it as a system property. */
    static final String DB_KIND = System.getProperty("quarkus.datasource.db-kind", "postgresql");

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar
                    .addClasses(JdbcTestService.class, CollectorConnector.class, SimpleStringMapper.class)
                    .addAsResource(documentedDdl(), "db/outbox/V1__outbox.sql"))
            .overrideConfigKey("mp.messaging.outgoing.test-channel.connector", "test-collector")
            .overrideConfigKey("mp.messaging.outgoing.test-channel.outbox.relay.enabled", "false")
            .overrideConfigKey("quarkus.flyway.migrate-at-start", "true")
            .overrideConfigKey("quarkus.flyway.clean-at-start", "true")
            .overrideConfigKey("quarkus.flyway.locations", "db/outbox")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql");

    @Inject
    JdbcTestService service;

    @Test
    void documentedSchemaPassesTheCheckAndStoresRecords() {
        OutboxStore store = service.createStore();
        service.persistWithKey(store, "key-1", "first");
        service.persistWithKey(store, "key-1", "second");

        List<OutboxRecord> claimed = store.claim(
                new ClaimRequest(10, Duration.ofSeconds(30), true, Set.of()))
                .await().indefinitely();
        assertThat(claimed).extracting(r -> new String(r.getPayload())).containsExactly("first", "second");
        assertThat(claimed.get(0).getSeq()).isLessThan(claimed.get(1).getSeq());

        RuntimeException longError = new RuntimeException("x".repeat(5000));
        store.retry(claimed.get(0), Instant.now(), longError).await().indefinitely();
        store.park(claimed.get(1), longError).await().indefinitely();
        store.release(List.of(claimed.get(0))).await().indefinitely();

        List<OutboxRecord> reclaimed = store.claim(
                new ClaimRequest(10, Duration.ofSeconds(30), true, Set.of()))
                .await().indefinitely();
        assertThat(reclaimed).hasSize(1);
        assertThat(reclaimed.get(0).getMsgKey()).isEqualTo("key-1");
        assertThat(reclaimed.get(0).getLastError()).hasSize(JdbcOutboxStore.LAST_ERROR_LENGTH);
        assertThat(store.renewLease(Duration.ofSeconds(30)).await().indefinitely()).isTrue();
        assertThat(store.stats().await().indefinitely().failed()).isEqualTo(1);
    }

    @Test
    void theScriptInTheRuntimeJarIsTheDocumentedOne() throws IOException {
        String bundled;
        try (InputStream in = Thread.currentThread().getContextClassLoader()
                .getResourceAsStream("META-INF/quarkus-messaging-outbox/jdbc/" + DB_KIND + ".sql")) {
            assertThat(in).isNotNull();
            bundled = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        assertThat(statements(bundled)).isEqualTo(statements(Files.readString(documentedDdl().toPath())));
    }

    private static List<String> statements(String script) {
        return Arrays.stream(script.replaceAll("--[^\\n]*", "").split(";"))
                .map(s -> s.strip().replaceAll("\\s+", " "))
                .filter(s -> !s.isEmpty())
                .toList();
    }

    /** Finds the documented DDL by walking up from the working directory to the repository root. */
    static File documentedDdl() {
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null) {
            Path candidate = dir.resolve("docs/modules/ROOT/examples/ddl/" + DB_KIND + ".sql");
            if (Files.exists(candidate)) {
                return candidate.toFile();
            }
            dir = dir.getParent();
        }
        throw new IllegalStateException("No documented DDL for database kind '" + DB_KIND + "'");
    }
}
