package io.quarkiverse.messaging.outbox.spi;

import java.util.Set;

import io.smallrye.mutiny.Uni;

/**
 * Writes outbox records in the caller's transaction. Every store implements it. A store that the relay can also read
 * implements {@link OutboxStore}; a store that only implements this interface is <em>write-only</em>: something else
 * relays its records, and the channel's relay is disabled.
 * <p>
 * Implementations are created by a {@link Factory} bean, qualified with {@code @Identifier}, and selected per channel
 * with {@code outbox.store}.
 */
public interface OutboxWriter {

    /**
     * Writes the record in the caller's transaction. The store sets the record's {@code seq} once the record is
     * inserted, unless it declares {@link Feature#ASSIGNS_ID}.
     * <p>
     * The emitter subscribes to the returned {@code Uni} on the caller's thread, inside the caller's transaction,
     * before {@code send()} completes: a store bound to a thread-local transaction, such as JTA, can join it there.
     * The {@code Uni} completes when the record is written, not when it is delivered. A failure fails the send with
     * the same exception.
     * <p>
     * A record that carries {@code claimedBy} and {@code claimedUntil} is written claimed: the relay skips it until
     * the claim expires. Optimistic mode writes records this way to hold them (see {@link HoldingWriter}).
     */
    Uni<Void> write(OutboxWrite write);

    /** What this writer can do, checked at startup against the channel's configuration. */
    default Set<Feature> features() {
        return Set.of();
    }

    /** Behaviours of {@link #write} that the channel's configuration may depend on. */
    enum Feature {

        /**
         * The store gives the record its id. The emitter assigns none, {@code OutboxMetadata.withId} fails the send,
         * and the channel's relay must be disabled: the relay, optimistic mode and Kafka exactly-once all key on the
         * emitter's id.
         */
        ASSIGNS_ID,

        /**
         * {@link OutboxWrite#afterCommit()} runs after the caller's transaction commits, and only then, and
         * {@link HoldingWriter#hookCommit} can hook into that transaction. Without it, a channel that sets
         * {@code outbox.optimistic.rollback-handler} is refused at startup: the handler would never be called.
         */
        COMMIT_HOOK,

        /**
         * The store honours {@code outbox.remove-after-insert}: it deletes the record in the transaction that writes
         * it. Without it, a channel that sets {@code outbox.remove-after-insert=true} is refused at startup.
         */
        REMOVE_AFTER_INSERT,

        /**
         * The store honours {@code outbox.locked-write}: on an ordered channel, {@link #write} takes a lock scoped to
         * the caller's transaction on the record's ordering scope (the channel and key with {@code ordering=key},
         * the channel with {@code ordering=strict}) before inserting it. Two writers of one scope then commit in the
         * order they insert. Without it, a channel that sets {@code outbox.locked-write=true} is refused at startup.
         */
        LOCKED_WRITE
    }

    /** Creates the writer for one channel. Implementations are CDI beans qualified with {@code @Identifier}. */
    interface Factory {
        OutboxWriter create(OutboxStoreContext context);
    }
}
