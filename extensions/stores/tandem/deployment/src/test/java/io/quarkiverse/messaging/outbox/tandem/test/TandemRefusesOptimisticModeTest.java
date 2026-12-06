package io.quarkiverse.messaging.outbox.tandem.test;

import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/** Optimistic mode needs a store that holds records, which Tandem doesn't. */
public class TandemRefusesOptimisticModeTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = CheckedSender.refused("mp.messaging.outgoing.checked.outbox.mode", "optimistic",
            "outbox.mode=optimistic on channel 'checked' needs a store that holds records");

    @Test
    void startupFails() {
        fail("Startup should have failed");
    }
}
