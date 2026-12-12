package io.quarkiverse.messaging.outbox.spi;

import java.time.Duration;
import java.util.Collection;

import io.smallrye.mutiny.Uni;

/**
 * What optimistic mode needs from a store, on top of {@link OutboxWriter}. A channel with
 * {@code outbox.mode=optimistic} fails at startup when its store does not implement it. The channel's relay must
 * also be enabled, and its record source must honour claims, since that is what keeps a held record from being sent.
 * <p>
 * Optimistic mode sends each message to the broker at once, and writes the record only when the broker has not
 * acked it in time. A record written while the send has no outcome yet is <em>held</em>: written claimed by a
 * holder, an owner whose name starts with {@link #HOLDER_PREFIX}, so the relay skips it. The emitter renews the hold
 * while the send is pending, and ends it once the send has an outcome. If the hold expires, the relay sends the
 * record.
 * <p>
 * Holds are identified by the record's {@code seq}, the store's own key, which {@link OutboxWriter#write} sets.
 */
public interface HoldingWriter extends OutboxWriter {

    /**
     * The start of every holder name. A hold is not the claim of a relay: taking over a channel's lease clears
     * relay claims, and must leave holds alone.
     */
    String HOLDER_PREFIX = "hold-";

    /**
     * Hooks into the caller's transaction, so the emitter can decide at the last moment before the commit whether
     * the record must be written. {@link CommitHook#beforeCommit()} runs on the transaction's thread just before it
     * commits; the record it returns, if any, is written in that transaction. {@link CommitHook#afterCompletion}
     * runs once the transaction has completed.
     * <p>
     * Returns {@code false} when there is no transaction to hook into and the store accepts writes outside one: the
     * emitter then waits for the outcome in {@code send()}, and writes the record, if needed, through
     * {@link OutboxWriter#write}. Throws when a transaction is required but there is none, or when the transaction
     * is no longer active. Stores whose transactions offer no completion callbacks, such as Hibernate Reactive, keep
     * the default, which returns {@code false}.
     */
    default boolean hookCommit(CommitHook hook) {
        return false;
    }

    /**
     * Extends the holds on records written claimed by {@code holder}, while their direct sends are pending.
     * Records no longer claimed by {@code holder} are left alone.
     */
    Uni<Void> renewHolds(Collection<Long> seqs, String holder, Duration hold);

    /**
     * Ends the hold on a record written claimed by {@code holder}, once its direct send has an outcome. When
     * {@code delivered}, the record is deleted, or marked {@code SENT} with {@code keep}. Otherwise its claim is
     * cleared, and the relay sends it.
     * <p>
     * Matches only a record still claimed by {@code holder}, with an unexpired claim: once the hold has expired the
     * relay owns the record, and the record is left alone.
     *
     * @return whether a record matched
     */
    Uni<Boolean> endHold(long seq, String holder, boolean delivered, boolean keep);

    /** Callbacks around the caller's transaction, for {@link #hookCommit}. */
    interface CommitHook {

        /**
         * Runs on the transaction's thread just before it commits, and may block for a short time. Returns the
         * record to write in the transaction, or {@code null} to write nothing. A failure rolls the transaction
         * back.
         */
        OutboxRecord beforeCommit();

        /** Runs once the transaction has completed, on any thread. Must not block. */
        void afterCompletion(boolean committed);
    }
}
