package io.quarkiverse.messaging.outbox.tandem.test;

import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/** A Tandem channel can't enable this extension's relay: Tandem's relay publishes its rows. */
public class TandemRefusesRelayTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = CheckedSender.refused("mp.messaging.outgoing.checked.outbox.relay.enabled",
            "true", "is write-only", "outbox.relay.enabled=false");

    @Test
    void startupFails() {
        fail("Startup should have failed");
    }
}
