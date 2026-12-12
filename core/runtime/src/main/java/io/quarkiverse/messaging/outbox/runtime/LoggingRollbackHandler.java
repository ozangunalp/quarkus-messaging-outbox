package io.quarkiverse.messaging.outbox.runtime;

import java.util.concurrent.atomic.AtomicLong;

import org.eclipse.microprofile.reactive.messaging.Message;
import org.jboss.logging.Logger;

import io.quarkiverse.messaging.outbox.OptimisticRollbackHandler;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;

/** The default {@link OptimisticRollbackHandler}: logs a warning and counts the messages. */
final class LoggingRollbackHandler implements OptimisticRollbackHandler {

    private static final Logger log = Logger.getLogger(LoggingRollbackHandler.class);

    private final AtomicLong count = new AtomicLong();

    @Override
    public void onRollback(OutboxRecord record, Message<?> message) {
        long total = count.incrementAndGet();
        log.warnf("Outbox optimistic: message %s on channel '%s' reached the broker, but its transaction rolled back"
                + " (%d on this channel so far). Set outbox.optimistic.rollback-handler to handle it.",
                record.getId(), record.getChannel(), total);
    }

    /** The number of messages sent whose transaction rolled back. */
    long count() {
        return count.get();
    }
}
