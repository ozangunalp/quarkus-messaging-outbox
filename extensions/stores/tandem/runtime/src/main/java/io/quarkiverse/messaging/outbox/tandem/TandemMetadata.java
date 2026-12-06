package io.quarkiverse.messaging.outbox.tandem;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Message metadata for a channel whose store is {@code tandem}: what the Tandem row needs beyond the payload and the
 * key. Each value overrides the channel's configuration for this message.
 *
 * <pre>{@code
 * emitter.sendMessage(Message.of(event)
 *         .addMetadata(OutboxMetadata.withKey(order.id()))
 *         .addMetadata(TandemMetadata.aggregateType("Order").seq(order.version())));
 * }</pre>
 *
 * Immutable: each method returns a copy with one more value set.
 */
public final class TandemMetadata {

    private static final TandemMetadata EMPTY = new TandemMetadata(null, null, null, null);

    private final String aggregateType;
    private final String type;
    private final Long seq;
    private final Boolean lockedWrite;

    private TandemMetadata(String aggregateType, String type, Long seq, Boolean lockedWrite) {
        this.aggregateType = aggregateType;
        this.type = type;
        this.seq = seq;
        this.lockedWrite = lockedWrite;
    }

    /** Metadata with nothing set. */
    public static TandemMetadata empty() {
        return EMPTY;
    }

    /** Metadata with the row's {@code aggregate_type} set. */
    public static TandemMetadata withAggregateType(String aggregateType) {
        return EMPTY.aggregateType(aggregateType);
    }

    /** Metadata with the row's {@code type}, the CloudEvents {@code type} once relayed, set. */
    public static TandemMetadata withType(String type) {
        return EMPTY.type(type);
    }

    /** Metadata with the row's sequence number set: the application's number for this event, within its aggregate. */
    public static TandemMetadata withSeq(long seq) {
        return EMPTY.seq(seq);
    }

    /** Metadata that takes, or skips, the aggregate's advisory lock before the insert. */
    public static TandemMetadata withLockedWrite(boolean lockedWrite) {
        return EMPTY.lockedWrite(lockedWrite);
    }

    public TandemMetadata aggregateType(String aggregateType) {
        return new TandemMetadata(Objects.requireNonNull(aggregateType, "aggregateType"), type, seq, lockedWrite);
    }

    public TandemMetadata type(String type) {
        return new TandemMetadata(aggregateType, Objects.requireNonNull(type, "type"), seq, lockedWrite);
    }

    public TandemMetadata seq(long seq) {
        return new TandemMetadata(aggregateType, type, seq, lockedWrite);
    }

    public TandemMetadata lockedWrite(boolean lockedWrite) {
        return new TandemMetadata(aggregateType, type, seq, lockedWrite);
    }

    public Optional<String> getAggregateType() {
        return Optional.ofNullable(aggregateType);
    }

    public Optional<String> getType() {
        return Optional.ofNullable(type);
    }

    public OptionalLong getSeq() {
        return seq == null ? OptionalLong.empty() : OptionalLong.of(seq);
    }

    public Optional<Boolean> getLockedWrite() {
        return Optional.ofNullable(lockedWrite);
    }

    @Override
    public String toString() {
        return "TandemMetadata{aggregateType=" + aggregateType + ", type=" + type + ", seq=" + seq
                + ", lockedWrite=" + lockedWrite + '}';
    }
}
