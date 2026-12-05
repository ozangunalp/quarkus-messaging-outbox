package io.quarkiverse.messaging.outbox.spi;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

import io.smallrye.mutiny.Uni;

/**
 * The relay side of a store: the operations the relay needs to read and settle the records an {@link OutboxWriter}
 * wrote. Implementations are created by a {@link Factory} bean, qualified with {@code @Identifier} (e.g.,
 * {@code "hibernate-orm"} or {@code "hibernate-reactive"}).
 * <p>
 * {@link #write} runs in the caller's transaction. All other methods run in short transactions of their own,
 * on a worker thread (Hibernate ORM) or a dedicated Vert.x context (Hibernate Reactive).
 */
public interface OutboxStore extends OutboxWriter {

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
     * Acquires the channel lease for {@code lease}, when it is free, expired, or already the caller's.
     * <p>
     * The caller does not hold the lease yet. If it obtains it, the same transaction clears the claims on the
     * channel's pending records: records claimed by a previous holder, or by the caller before it lost the lease, are
     * then claimed again in order instead of being skipped until their claims expire. Holds
     * ({@link HoldingWriter#HOLDER_PREFIX}) are not claims of a relay, and are left alone.
     *
     * @return whether the caller holds the lease
     */
    Uni<Boolean> acquireLease(Duration lease);

    /**
     * Extends the channel lease the caller holds to {@code lease} from now. Claims are left alone.
     * <p>
     * A free or expired lease is taken too, but without clearing claims: a caller that did not hold the lease uses
     * {@link #acquireLease} instead.
     *
     * @return whether the caller holds the lease
     */
    Uni<Boolean> renewLease(Duration lease);

    /** Gives up the channel lease, if the caller holds it. */
    Uni<Void> releaseLease();

    /** Returns the number of pending and failed records, and the age of the oldest pending record. */
    Uni<OutboxStats> stats();

    /** Deletes sent records older than {@code sentBefore}. Returns the number deleted. */
    Uni<Integer> purge(Instant sentBefore);

    /** Creates the store for one channel. Implementations are CDI beans qualified with {@code @Identifier}. */
    interface Factory extends OutboxWriter.Factory {
        @Override
        OutboxStore create(OutboxStoreContext context);
    }
}
