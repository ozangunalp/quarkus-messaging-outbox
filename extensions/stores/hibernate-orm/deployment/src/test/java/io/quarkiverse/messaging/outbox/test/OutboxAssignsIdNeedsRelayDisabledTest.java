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

/** A store that assigns ids can't have the relay enabled: the relay keys on the emitter's id. */
public class OutboxAssignsIdNeedsRelayDisabledTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(TestWriters.class, Sender.class, CollectorConnector.class,
                    TestWriters.OrmVariantFactory.class))
            .overrideConfigKey("mp.messaging.outgoing.checked.connector", "test-collector")
            .overrideConfigKey("mp.messaging.outgoing.checked.outbox.store", "orm-variant")
            .overrideConfigKey("mp.messaging.outgoing.checked.outbox.test.variant", "assigns-id")
            .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql")
            .assertException(startupFailsWith("assigns the outbox ID itself", "outbox.relay.enabled=false"));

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
