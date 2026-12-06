package io.quarkiverse.messaging.outbox.jdbc.test;

import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/** Locked writes only order the records of ordered channels: {@code ordering=none} is refused at startup. */
public class JdbcLockedWriteUnorderedTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(JdbcTestService.class, CollectorConnector.class,
                    SimpleStringMapper.class))
            .overrideConfigKey("mp.messaging.outgoing.test-channel.connector", "test-collector")
            .overrideConfigKey("mp.messaging.outgoing.test-channel.outbox.relay.enabled", "false")
            .overrideConfigKey("mp.messaging.outgoing.test-channel.outbox.ordering", "none")
            .overrideConfigKey("mp.messaging.outgoing.test-channel.outbox.locked-write", "true")
            .overrideConfigKey("quarkus.messaging-outbox.jdbc.create-tables", "true")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql")
            .assertException(t -> {
                Throwable cause = t;
                while (cause != null) {
                    String message = String.valueOf(cause.getMessage());
                    if (message.contains("outbox.locked-write=true is set on channel 'test-channel', whose ordering"
                            + " is none")) {
                        return;
                    }
                    cause = cause.getCause();
                }
                fail("Expected a startup failure about ordering=none, got: " + t);
            });

    @Test
    void startupFails() {
        fail("Startup should have failed");
    }
}
