package io.quarkiverse.messaging.outbox.test;

import static io.quarkiverse.messaging.outbox.test.TestWriters.startupFailsWith;
import static org.junit.jupiter.api.Assertions.fail;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkus.test.QuarkusExtensionTest;

/** The outbox-write-only connector sends nothing, so it is refused on a channel whose relay is enabled. */
public class OutboxWriteOnlyConnectorNeedsRelayDisabledTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(TestWriters.class, Sender.class))
            .overrideConfigKey("mp.messaging.outgoing.checked.connector", "outbox-write-only")
            .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql")
            .assertException(startupFailsWith("outbox-write-only", "relay is enabled"));

    @Test
    void startupFails() {
        fail("Startup should have failed");
    }

    @ApplicationScoped
    public static class Sender {

        @Inject
        @Channel("checked")
        OutboxEmitter<String> emitter;
    }
}
