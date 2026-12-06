package io.quarkiverse.messaging.outbox.tandem.test;

import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/** An unknown wakeup mechanism is refused at startup. */
public class TandemRefusesUnknownWakeupTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = CheckedSender.refused("tandem.outbox.wakeup", "listen",
            "tandem.outbox.wakeup must be 'none' or 'pg-notify', not 'listen'");

    @Test
    void startupFails() {
        fail("Startup should have failed");
    }
}
