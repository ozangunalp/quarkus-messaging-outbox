package io.quarkiverse.messaging.outbox.spi;

import java.util.Objects;

import org.eclipse.microprofile.reactive.messaging.Metadata;

/**
 * One write, for {@link OutboxWriter#write}.
 *
 * @param record the record to write
 * @param metadata the metadata of the message being sent, so that a store can read options of its own from it.
 *        Connector metadata is also stored in the record's headers by the metadata converters, on channels the relay
 *        sends.
 * @param afterCommit called once the caller's transaction commits, to signal the relay; never {@code null}
 */
public record OutboxWrite(OutboxRecord record, Metadata metadata, Runnable afterCommit) {

    private static final Runnable NOTHING = () -> {
    };

    public OutboxWrite {
        Objects.requireNonNull(record, "record");
        metadata = metadata == null ? Metadata.empty() : metadata;
        afterCommit = afterCommit == null ? NOTHING : afterCommit;
    }

    /** A write with no metadata and nothing to call after the commit. */
    public static OutboxWrite of(OutboxRecord record) {
        return new OutboxWrite(record, Metadata.empty(), NOTHING);
    }

    /** A write with no metadata. */
    public static OutboxWrite of(OutboxRecord record, Runnable afterCommit) {
        return new OutboxWrite(record, Metadata.empty(), afterCommit);
    }
}
