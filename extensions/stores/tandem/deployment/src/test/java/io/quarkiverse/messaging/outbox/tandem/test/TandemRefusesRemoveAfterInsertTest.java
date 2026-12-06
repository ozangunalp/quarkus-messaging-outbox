package io.quarkiverse.messaging.outbox.tandem.test;

import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/** Tandem's relay deletes the rows it published: remove-after-insert is refused. */
public class TandemRefusesRemoveAfterInsertTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = CheckedSender.refused("mp.messaging.outgoing.checked.outbox.remove-after-insert",
            "true", "outbox.remove-after-insert=true", "does not support it");

    @Test
    void startupFails() {
        fail("Startup should have failed");
    }
}
