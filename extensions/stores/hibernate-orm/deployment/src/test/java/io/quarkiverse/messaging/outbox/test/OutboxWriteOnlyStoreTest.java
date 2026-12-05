package io.quarkiverse.messaging.outbox.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.inject.Inject;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkiverse.messaging.outbox.OutboxMetadata;
import io.quarkiverse.messaging.outbox.runtime.OutboxEmitterFactory;
import io.quarkiverse.messaging.outbox.spi.OutboxMetadataConverter;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.test.TestWriters.RecordingWriterFactory;
import io.quarkus.test.QuarkusExtensionTest;
import io.smallrye.common.annotation.Identifier;

/**
 * Channels on a write-only store: the channel starts with the {@code outbox-write-only} connector and no relay, and
 * each send reaches the writer with the message's metadata.
 */
public class OutboxWriteOnlyStoreTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(TestWriters.class, RecordingWriterFactory.class,
                    Sender.class, Marker.class, MarkingConverter.class))
            .overrideConfigKey("mp.messaging.outgoing.write-only.connector", "outbox-write-only")
            .overrideConfigKey("mp.messaging.outgoing.write-only.outbox.store", "recording")
            .overrideConfigKey("mp.messaging.outgoing.assigns-id.connector", "outbox-write-only")
            .overrideConfigKey("mp.messaging.outgoing.assigns-id.outbox.store", "recording")
            .overrideConfigKey("mp.messaging.outgoing.assigns-id.outbox.test.features", "ASSIGNS_ID")
            .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql");

    @Inject
    Sender sender;

    @Inject
    @Identifier("recording")
    RecordingWriterFactory writer;

    @Inject
    @Any
    OutboxEmitterFactory factory;

    @BeforeEach
    void clear() {
        writer.clear();
    }

    @Test
    void aSendReachesTheWriterWithTheMessagesMetadata() {
        sender.writeOnly(Message.of("hello", Metadata.of(new Marker("mine"))));

        assertThat(writer.writes()).singleElement().satisfies(write -> {
            OutboxRecord record = write.record();
            assertThat(new String(record.getPayload(), StandardCharsets.UTF_8)).isEqualTo("hello");
            assertThat(record.getId()).as("the emitter assigns the id").isNotNull();
            assertThat(write.metadata().get(Marker.class)).contains(new Marker("mine"));
            // The converters' header format is for our relay, which doesn't read this channel.
            assertThat(record.getHeaders()).doesNotContainKey(MarkingConverter.HEADER);
        });
    }

    @Test
    void theChannelHasNoRelay_andTheStoreIsNotListedForTheRelay() {
        assertThat(factory.getStores()).doesNotContainKey("write-only");
    }

    @Test
    void theWriterSeesTheMappersContentType() {
        assertThat(writer.context("write-only").getContentType()).contains("application/json");
    }

    @Test
    void aStoreThatAssignsIds_getsNoIdFromTheEmitter() {
        sender.assignsId(Message.of("no-id"));

        assertThat(writer.writes()).singleElement()
                .satisfies(write -> assertThat(write.record().getId()).isNull());
    }

    @Test
    void aStoreThatAssignsIds_refusesAnIdSetByTheApplication() {
        Message<String> withId = Message.of("with-id", Metadata.of(OutboxMetadata.withId(UUID.randomUUID())));

        assertThatThrownBy(() -> sender.assignsId(withId))
                .hasMessageContaining("assigns the outbox ID itself");
        assertThat(writer.writes()).isEmpty();
    }

    public record Marker(String value) {
    }

    /** Stores a header on every record whose store our relay reads. */
    @ApplicationScoped
    public static class MarkingConverter implements OutboxMetadataConverter {

        static final String HEADER = "test.marked";

        @Override
        public Map<String, Object> extract(Message<?> message) {
            return Map.of(HEADER, "yes");
        }

        @Override
        public Metadata restore(OutboxRecord record) {
            return Metadata.empty();
        }
    }

    @ApplicationScoped
    public static class Sender {

        @Inject
        @Channel("write-only")
        OutboxEmitter<String> writeOnly;

        @Inject
        @Channel("assigns-id")
        OutboxEmitter<String> assignsId;

        void writeOnly(Message<String> message) {
            writeOnly.sendMessageAndAwait(message);
        }

        void assignsId(Message<String> message) {
            assignsId.sendMessageAndAwait(message);
        }
    }
}
