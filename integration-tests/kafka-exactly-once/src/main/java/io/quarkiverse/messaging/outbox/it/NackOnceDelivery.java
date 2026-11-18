package io.quarkiverse.messaging.outbox.it;

import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.eclipse.microprofile.reactive.messaging.Message;

import io.quarkiverse.messaging.outbox.spi.OutboxDelivery;
import io.quarkiverse.messaging.outbox.spi.OutboxDeliveryContext;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.smallrye.common.annotation.Identifier;
import io.smallrye.mutiny.Uni;

/**
 * A delivery that wraps the real Kafka transactional delivery but nacks the third send,
 * forcing an abort and retry of the batch. Used to verify that retries don't cause duplicates.
 */
public class NackOnceDelivery implements OutboxDelivery {

    static final int FAIL_AT_SEND = 3;

    private final OutboxDelivery delegate;
    private final AtomicInteger sendCount = new AtomicInteger();

    NackOnceDelivery(OutboxDelivery delegate) {
        this.delegate = delegate;
    }

    @Override
    public boolean batched() {
        return true;
    }

    @Override
    public Uni<Set<Long>> open() {
        return delegate.open();
    }

    @Override
    public void send(OutboxRecord record, Message<?> message) {
        int n = sendCount.incrementAndGet();
        if (n == FAIL_AT_SEND) {
            message.nack(new RuntimeException("Injected failure at send #" + n));
            return;
        }
        delegate.send(record, message);
    }

    @Override
    public boolean hasRoomFor(OutboxRecord record) {
        return delegate.hasRoomFor(record);
    }

    @Override
    public Uni<Void> commit(List<OutboxRecord> batch) {
        return delegate.commit(batch);
    }

    @Override
    public Uni<Void> abort() {
        return delegate.abort();
    }

    @Override
    public Uni<Void> close() {
        return delegate.close();
    }

    @Identifier("kafka-transactional-nack-once")
    @ApplicationScoped
    public static class Factory implements OutboxDelivery.Factory {

        @Inject
        @Identifier("kafka-transactional")
        OutboxDelivery.Factory kafkaFactory;

        @Override
        public OutboxDelivery create(OutboxDeliveryContext context) {
            return new NackOnceDelivery(kafkaFactory.create(context));
        }
    }
}
