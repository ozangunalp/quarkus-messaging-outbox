package io.quarkiverse.messaging.outbox.spi;

import java.util.List;
import java.util.Set;

import org.eclipse.microprofile.reactive.messaging.Message;

import io.smallrye.mutiny.Uni;

/**
 * Sends outbox records to their final destination. The default implementation forwards them to the channel's
 * connector through its {@link io.smallrye.mutiny.subscription.MultiEmitter MultiEmitter}. A custom delivery
 * can send directly to a broker, for example in a Kafka transaction.
 * <p>
 * <b>Experimental.</b> This SPI may change in a future release.
 *
 * <h2>Lifecycle</h2>
 * <ol>
 * <li>{@link #open()} is called once after a start or restart, before the first send. The dispatcher holds
 * records accepted meanwhile.</li>
 * <li>{@link #send} is called for each record that the dispatcher emits.</li>
 * <li>{@link #close()} is called on shutdown or when the relay loses access to the channel.</li>
 * </ol>
 * After {@link #close()}, a new {@link #open()} may follow if the relay restarts.
 *
 * <h2>Batch mode</h2>
 * When {@link #batched()} returns {@code true}, the dispatcher groups sends into batches that are committed
 * atomically. See the methods below for details. Batch mode is declared here so that patch 2 does not change
 * this interface.
 *
 * <h2>Threads</h2>
 * {@link #send} is called on the relay's context. {@link #open()}, {@link #commit}, {@link #abort} and
 * {@link #close()} return Unis that may complete on any thread.
 *
 * @see Factory
 */
public interface OutboxDelivery {

    /**
     * Called before the first send after each start. Returns the seqs of records the destination already has,
     * so the dispatcher can skip them instead of sending duplicates.
     * <p>
     * The default returns an empty set, which means no records are skipped.
     */
    default Uni<Set<Long>> open() {
        return Uni.createFrom().item(Set.of());
    }

    /**
     * Sends one record. The outcome is reported through the message's ack or nack, as with the channel
     * emitter today.
     */
    void send(OutboxRecord record, Message<?> message);

    /**
     * Whether an ack only means "in the current batch" and the batch settles at {@link #commit}.
     * When {@code false} (the default), each ack settles immediately.
     */
    default boolean batched() {
        return false;
    }

    /**
     * Whether the current batch has room for one more record. Only called when {@link #batched()} is
     * {@code true}. The default always returns {@code true}.
     */
    default boolean hasRoomFor(OutboxRecord record) {
        return true;
    }

    /**
     * Commits the current batch atomically. Only called when {@link #batched()} is {@code true}.
     * The default completes immediately.
     */
    default Uni<Void> commit(List<OutboxRecord> batch) {
        return Uni.createFrom().voidItem();
    }

    /**
     * Aborts the current batch. Only called when {@link #batched()} is {@code true}.
     * The default completes immediately.
     */
    default Uni<Void> abort() {
        return Uni.createFrom().voidItem();
    }

    /**
     * Closes this delivery. Called on shutdown or when the relay loses access to the channel.
     * The default completes immediately.
     */
    default Uni<Void> close() {
        return Uni.createFrom().voidItem();
    }

    /**
     * Creates the delivery for one channel. Implementations are CDI beans qualified with
     * {@link io.smallrye.common.annotation.Identifier @Identifier}.
     */
    interface Factory {

        OutboxDelivery create(OutboxDeliveryContext context);
    }
}
