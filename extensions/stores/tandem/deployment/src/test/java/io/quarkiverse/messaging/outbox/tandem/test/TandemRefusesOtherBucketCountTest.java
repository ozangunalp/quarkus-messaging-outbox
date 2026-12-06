package io.quarkiverse.messaging.outbox.tandem.test;

import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/** A bucket count other than the one stored in tandem_meta is refused at startup, as Tandem's write side does. */
public class TandemRefusesOtherBucketCountTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = CheckedSender.refused("tandem.outbox.bucket-count", "8", "bucket");

    @Test
    void startupFails() {
        fail("Startup should have failed");
    }
}
