package io.quarkiverse.messaging.outbox.tandem.test;

import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/** An aggregate type longer than Tandem's column is refused at startup. */
public class TandemRefusesLongAggregateTypeTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = CheckedSender.refused(
            "mp.messaging.outgoing.checked.outbox.tandem.aggregate-type",
            "x".repeat(256), "outbox.tandem.aggregate-type of channel 'checked' must have 1 to 255 characters");

    @Test
    void startupFails() {
        fail("Startup should have failed");
    }
}
