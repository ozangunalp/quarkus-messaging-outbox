package io.quarkiverse.messaging.outbox.runtime;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.jboss.logging.Logger;

import io.quarkiverse.messaging.outbox.spi.HoldingWriter;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;

/**
 * The records an optimistic emitter wrote held, while their direct sends have no outcome.
 * <p>
 * A held record is written claimed by {@link #holder()}, so the relay skips it. While the send is pending, the hold
 * is renewed. Once the send has an outcome the hold ends: an ack deletes the record, a nack clears the claim and the
 * relay sends the record. If this instance stops, the holds expire and the relay sends the records.
 * <p>
 * Ending a hold may find no record: under Hibernate Reactive the write may not be committed yet, or it was rolled
 * back. The end is retried at each renewal until the hold has expired; the store matches only an unexpired claim of
 * this holder, so a retry never touches a record the relay has claimed since.
 */
final class OptimisticHolds {

    private static final Logger log = Logger.getLogger(OptimisticHolds.class);

    private final HoldingWriter store;
    private final String channel;
    private final String holder = HoldingWriter.HOLDER_PREFIX + UUID.randomUUID();
    private final Duration hold;
    private final boolean keep;
    private final Runnable signal;
    private final Clock clock;
    /** By seq. */
    private final Map<Long, Hold> holds = new ConcurrentHashMap<>();
    private final ScheduledFuture<?> renewal;

    OptimisticHolds(HoldingWriter store, String channel, Duration hold, boolean keep, Runnable signal, Clock clock,
            ScheduledExecutorService scheduler) {
        this.store = store;
        this.channel = channel;
        this.hold = hold;
        this.keep = keep;
        this.signal = signal;
        this.clock = clock;
        long period = Math.max(1, hold.toMillis() / 3);
        this.renewal = scheduler.scheduleAtFixedRate(this::renew, period, period, TimeUnit.MILLISECONDS);
    }

    /** The claim owner of held records. Distinct from the relay's, so ending a hold never touches a relay claim. */
    String holder() {
        return holder;
    }

    /** Marks the record as held: written with it, the relay skips the record until the hold ends or expires. */
    void markHeld(OutboxRecord record) {
        record.setClaimedBy(holder);
        record.setClaimedUntil(clock.instant().plus(hold));
    }

    /**
     * Tracks a held record once it is written, and its {@code seq} is set. {@code outcome} completes with whether
     * the direct send was acked; it fails if the send has no outcome in time, which ends the hold like a nack.
     */
    void track(OutboxRecord record, CompletionStage<Boolean> outcome) {
        Hold h = new Hold(record.getSeq(), record.getId(), record.getClaimedUntil());
        holds.put(h.seq, h);
        outcome.whenComplete((acked, failure) -> {
            if (failure != null) {
                log.debugf("Outbox optimistic: no outcome for the direct send of %s on channel '%s', releasing it to"
                        + " the relay", h.id, channel);
            }
            h.delivered = failure == null && Boolean.TRUE.equals(acked);
            h.settled = true;
            end(h);
        });
    }

    /** The number of tracked holds, for tests. */
    int size() {
        return holds.size();
    }

    private void end(Hold h) {
        if (!h.ending.compareAndSet(false, true)) {
            return;
        }
        store.endHold(h.seq, holder, h.delivered, keep).subscribe().with(matched -> {
            h.ending.set(false);
            if (matched) {
                holds.remove(h.seq);
                if (!h.delivered) {
                    signal.run();
                }
            } else if (expired(h)) {
                // The write was rolled back, or the hold expired and the relay owns the record.
                holds.remove(h.seq);
            }
        }, failure -> {
            h.ending.set(false);
            log.debugf(failure, "Outbox optimistic: could not end the hold of %s on channel '%s'", h.id, channel);
            if (expired(h)) {
                holds.remove(h.seq);
            }
        });
    }

    private boolean expired(Hold h) {
        return clock.instant().isAfter(h.until);
    }

    private void renew() {
        try {
            List<Long> pending = new ArrayList<>();
            for (Hold h : holds.values()) {
                if (h.settled) {
                    end(h);
                } else if (expired(h)) {
                    log.warnf("Outbox optimistic: the hold of %s on channel '%s' expired while its direct send was"
                            + " pending, the relay sends it", h.id, channel);
                    holds.remove(h.seq);
                } else {
                    pending.add(h.seq);
                }
            }
            if (pending.isEmpty()) {
                return;
            }
            Instant until = clock.instant().plus(hold);
            store.renewHolds(pending, holder, hold).subscribe().with(v -> {
                for (Long seq : pending) {
                    Hold h = holds.get(seq);
                    if (h != null) {
                        h.until = until;
                    }
                }
            }, failure -> log.warnf(failure, "Outbox optimistic: could not renew %d holds on channel '%s'",
                    pending.size(), channel));
        } catch (RuntimeException e) {
            // A failure must not cancel the periodic renewal.
            log.warnf(e, "Outbox optimistic: hold renewal failed on channel '%s'", channel);
        }
    }

    void close() {
        renewal.cancel(false);
    }

    private static final class Hold {
        final long seq;
        /** The outbox ID, for logs. */
        final UUID id;
        volatile Instant until;
        volatile boolean settled;
        volatile boolean delivered;
        final AtomicBoolean ending = new AtomicBoolean();

        Hold(long seq, UUID id, Instant until) {
            this.seq = seq;
            this.id = id;
            this.until = until;
        }
    }
}
