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

/** Optimistic mode needs the relay, which sends what the direct send could not. */
public class OutboxOptimisticNeedsRelayTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(TestWriters.class, Sender.class, CollectorConnector.class))
            .overrideConfigKey("mp.messaging.outgoing.checked.connector", "test-collector")
            .overrideConfigKey("mp.messaging.outgoing.checked.outbox.mode", "optimistic")
            .overrideConfigKey("mp.messaging.outgoing.checked.outbox.relay.enabled", "false")
            .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql")
            .assertException(startupFailsWith("outbox.mode=optimistic", "needs the relay"));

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
