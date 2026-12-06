package io.quarkiverse.messaging.outbox.tandem.test;

import static org.junit.jupiter.api.Assertions.fail;

import jakarta.enterprise.context.ApplicationScoped;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.messaging.outbox.jackson.JacksonOutboxRecordMapper;
import io.quarkus.test.QuarkusExtensionTest;

/** Tandem's payload column is jsonb: a mapper that doesn't produce JSON is refused at startup. */
public class TandemRefusesNonJsonMapperTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = CheckedSender.refused(new Class<?>[] { BinaryMapper.class },
            "mp.messaging.outgoing.checked.outbox.tandem.type", "com.example.Checked",
            "Channel 'checked' writes to Tandem, whose payload column is jsonb",
            "'application/octet-stream'");

    @Test
    void startupFails() {
        fail("Startup should have failed");
    }

    /** Replaces the Jackson mapper, which is a reserve bean. */
    @ApplicationScoped
    public static class BinaryMapper extends JacksonOutboxRecordMapper {

        @Override
        public String contentType() {
            return "application/octet-stream";
        }
    }
}
