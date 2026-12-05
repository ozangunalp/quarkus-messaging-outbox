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

/** A rollback handler is refused when the store can't hook into the commit: it would never be called. */
public class OutboxRollbackHandlerNeedsCommitHookTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(TestWriters.class, Sender.class, CollectorConnector.class,
                    TestWriters.OrmVariantFactory.class))
            .overrideConfigKey("mp.messaging.outgoing.checked.connector", "test-collector")
            .overrideConfigKey("mp.messaging.outgoing.checked.outbox.store", "orm-variant")
            .overrideConfigKey("mp.messaging.outgoing.checked.outbox.test.variant", "no-commit-hook")
            .overrideConfigKey("mp.messaging.outgoing.checked.outbox.mode", "optimistic")
            .overrideConfigKey("mp.messaging.outgoing.checked.outbox.optimistic.rollback-handler", "compensate")
            .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql")
            .assertException(startupFailsWith("outbox.optimistic.rollback-handler", "never be called"));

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
