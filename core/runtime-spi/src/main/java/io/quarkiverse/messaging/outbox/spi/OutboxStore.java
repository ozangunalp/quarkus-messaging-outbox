package io.quarkiverse.messaging.outbox.spi;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

import io.smallrye.mutiny.Uni;

/**
 * Persistence operations for the outbox table. Implementations are created by a {@link Factory} bean,
 * qualified with {@code @Identifier} (e.g., {@code "hibernate-orm"} or {@code "hibernate-reactive"}).
 * <p>
 * {@link #persist} runs in the caller's transaction. All other methods run in short transactions of their own,
 * on a worker thread (Hibernate ORM) or a dedicated Vert.x context (Hibernate Reactive).
 */
public interface OutboxStore {

    /**
     * Writes the record in the caller's transaction. {@code afterCommit} is called once the transaction
     * commits, to signal the relay. The returned Uni completes when the record is written, not when it
     * is delivered.
     * <p>
     * A record that carries {@code claimedBy} and {@code claimedUntil} is written claimed: the relay skips it until
     * the claim expires. Optimistic mode writes records this way to hold them while the direct send is pending.
     */
    Uni<Void> persist(OutboxRecord record, Runnable afterCommit);

    /**
     * Claims up to {@link ClaimRequest#max()} pending records, oldest first, using
     * {@code SELECT ... FOR UPDATE SKIP LOCKED}. Claimed records have their {@code claimedBy} and
     * {@code claimedUntil} set.
     */
    Uni<List<OutboxRecord>> claim(ClaimRequest request);

    /** Marks a record as delivered: deletes it, or marks it as {@code SENT} when {@code keep} is true. */
    Uni<Void> delivered(OutboxRecord record, boolean keep);

    /**
     * Marks the records with the given seqs as delivered, in one statement. Implementations should override
     * this for efficiency. The default loops over {@link #delivered(OutboxRecord, boolean)}.
     */
    default Uni<Void> delivered(Collection<Long> seqs, boolean keep) {
        Uni<Void> chain = Uni.createFrom().voidItem();
        for (long seq : seqs) {
            OutboxRecord r = new OutboxRecord();
            r.setSeq(seq);
            chain = chain.chain(() -> delivered(r, keep));
        }
        return chain;
    }

    /** Records a failed delivery attempt: sets the next attempt time and the error message. */
    Uni<Void> retry(OutboxRecord record, Instant nextAttempt, Throwable failure);

    /** Parks a record as {@code FAILED} after too many attempts or a non-retryable error. */
    Uni<Void> park(OutboxRecord record, Throwable failure);

    /** Gives claimed records back so they can be claimed again. */
    Uni<Void> release(List<OutboxRecord> records);

    /** Extends {@code claimedUntil} on the given records so their claims don't expire while in flight. */
    Uni<Void> renewClaims(List<UUID> recordIds, Duration lease);

    /**
     * Acquires or renews the channel lease, or gives it up when {@code lease} is zero.
     * <p>
     * With {@code acquire}, the caller does not hold the lease yet. If it obtains it, the same transaction clears
     * the claims on the channel's pending records: records claimed by a previous holder, or by the caller before it
     * lost the lease, are then claimed again in order instead of being skipped until their claims expire.
     *
     * @return whether the caller holds the lease
     */
    Uni<Boolean> holdLease(Duration lease, boolean acquire);

    /** Renews the channel lease, or gives it up when {@code lease} is zero. */
    default Uni<Boolean> holdLease(Duration lease) {
        return holdLease(lease, false);
    }

    /** Returns the number of pending and failed records, and the age of the oldest pending record. */
    Uni<OutboxStats> stats();

    /** Deletes sent records older than {@code sentBefore}. Returns the number deleted. */
    Uni<Integer> purge(Instant sentBefore);

    /**
     * Optimistic mode: hooks into the caller's transaction, so the emitter can decide at the last moment before
     * the commit whether the record must be written. {@link CommitHook#beforeCommit()} runs on the transaction's
     * thread just before it commits; the record it returns, if any, is written in that transaction.
     * {@link CommitHook#afterCompletion(boolean)} runs once the transaction has completed.
     * <p>
     * Returns {@code false} when there is no transaction to hook into and the store accepts writes outside one:
     * the emitter then writes the record, if needed, through {@link #persist}. Throws when a transaction is
     * required but there is none, or when the transaction is no longer active. Stores whose transactions offer
     * no completion callbacks, such as Hibernate Reactive, keep the default, which returns {@code false}.
     */
    default boolean hookCommit(CommitHook hook) {
        return false;
    }

    /**
     * Extends the holds on records written claimed by {@code holder}, while their direct sends are pending.
     * Records no longer claimed by {@code holder} are left alone.
     */
    default Uni<Void> renewHolds(List<UUID> recordIds, String holder, Duration hold) {
        return Uni.createFrom().failure(new UnsupportedOperationException(
                getClass().getName() + " does not support optimistic mode"));
    }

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
    default Uni<Boolean> endHold(UUID recordId, String holder, boolean delivered, boolean keep) {
        return Uni.createFrom().failure(new UnsupportedOperationException(
                getClass().getName() + " does not support optimistic mode"));
    }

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

    /** Creates the store for one channel. Implementations are CDI beans qualified with {@code @Identifier}. */
    interface Factory {
        OutboxStore create(OutboxStoreContext context);
    }
}
