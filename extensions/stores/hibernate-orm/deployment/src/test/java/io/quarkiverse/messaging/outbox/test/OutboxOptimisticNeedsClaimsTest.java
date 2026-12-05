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

/** Optimistic mode needs a record source that honours claims: holds are claims. */
public class OutboxOptimisticNeedsClaimsTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(TestWriters.class, Sender.class, CollectorConnector.class,
                    TestWriters.ClaimBlindSourceFactory.class))
            .overrideConfigKey("mp.messaging.outgoing.checked.connector", "test-collector")
            .overrideConfigKey("mp.messaging.outgoing.checked.outbox.mode", "optimistic")
            .overrideConfigKey("mp.messaging.outgoing.checked.outbox.relay.source", "claim-blind")
            .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql")
            .assertException(startupFailsWith("outbox.mode=optimistic", "'claim-blind'", "honours claims"));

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
