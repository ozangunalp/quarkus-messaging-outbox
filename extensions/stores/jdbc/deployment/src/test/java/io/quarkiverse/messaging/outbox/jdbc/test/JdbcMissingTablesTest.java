package io.quarkiverse.messaging.outbox.jdbc.test;

import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/** Without the tables, and without create-tables, startup fails and says how to create them. */
public class JdbcMissingTablesTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(JdbcTestService.class, CollectorConnector.class,
                    SimpleStringMapper.class))
            .overrideConfigKey("mp.messaging.outgoing.test-channel.connector", "test-collector")
            .overrideConfigKey("mp.messaging.outgoing.test-channel.outbox.relay.enabled", "false")
            .overrideConfigKey("quarkus.messaging-outbox.table-name", "missing_outbox")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql")
            .assertException(t -> {
                Throwable cause = t;
                while (cause != null) {
                    String message = String.valueOf(cause.getMessage());
                    if (message.contains("missing_outbox") && message.contains("create-tables=true")) {
                        return;
                    }
                    cause = cause.getCause();
                }
                fail("Expected a startup failure about the missing tables, got: " + t);
            });

    @Test
    void startupFails() {
        fail("Startup should have failed");
    }
}
