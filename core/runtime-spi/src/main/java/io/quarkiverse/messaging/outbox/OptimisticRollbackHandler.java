package io.quarkiverse.messaging.outbox;

import org.eclipse.microprofile.reactive.messaging.Message;

import io.quarkiverse.messaging.outbox.spi.OutboxRecord;

/**
 * Called in optimistic mode when a message reached the broker, but the transaction that sent it rolled back.
 * The broker cannot take the message back: the handler can, for example, publish a compensating event, or
 * record the outbox ID so that consumers can discard the message.
 * <p>
 * Implementations are CDI beans qualified with {@code @Identifier}, selected per channel with
 * {@code outbox.optimistic.rollback-handler}. Without one, the extension logs a warning.
 * <p>
 * The handler is best effort. It runs once per message, on a worker thread and outside any transaction. It is
 * not called when the application crashes before the outcome is known, and it is never called with Hibernate
 * Reactive, whose transactions offer no completion callback.
 */
@FunctionalInterface
public interface OptimisticRollbackHandler {

    /**
     * @param record the record of the message, with its outbox ID, channel, key, serialized payload and headers
     * @param message the message passed to the emitter
     */
    void onRollback(OutboxRecord record, Message<?> message);
}
