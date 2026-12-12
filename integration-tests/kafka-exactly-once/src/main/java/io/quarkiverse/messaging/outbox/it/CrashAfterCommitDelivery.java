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
 * The Kafka transactional delivery, with a crash right after its first commit, or after another one.
 * <p>
 * When the first commit succeeds, the relay is told it lost access and never learns of the commit, so it forgets
 * the batch and never deletes its records: the state a crash between the commit and the delete leaves behind.
 * The records are claimed again once the relay restarts, and the delivery's progress must stop them from being sent
 * again.
 */
public class CrashAfterCommitDelivery implements OutboxDelivery {

    static final AtomicInteger crashes = new AtomicInteger();
    /** The crashes of the {@code lso-test} channel, counted apart. */
    static final AtomicInteger lsoCrashes = new AtomicInteger();

    private final OutboxDelivery delegate;
    private final OutboxDeliveryContext context;
    private final AtomicInteger crashCount;
    private final int crashAtCommit;
    private final AtomicInteger commits = new AtomicInteger();

    CrashAfterCommitDelivery(OutboxDelivery delegate, OutboxDeliveryContext context, AtomicInteger crashCount,
            int crashAtCommit) {
        this.delegate = delegate;
        this.context = context;
        this.crashCount = crashCount;
        this.crashAtCommit = crashAtCommit;
    }

    @Override
    public Uni<Void> commit(List<OutboxRecord> batch) {
        return delegate.commit(batch).onItem().transformToUni(v -> {
            if (commits.incrementAndGet() == crashAtCommit && crashCount.compareAndSet(0, 1)) {
                // The relay learns it lost access, and never learns the outcome of the commit: as after a crash, it
                // cannot delete the batch. Letting the outcome through as well would race with the lost access, and
                // the relay would delete the batch whenever the outcome reached its context first.
                context.getLostAccess().run();
                return Uni.createFrom().nothing();
            }
            return Uni.createFrom().voidItem();
        });
    }

    @Override
    public boolean batched() {
        return delegate.batched();
    }

    @Override
    public Uni<Set<Long>> open() {
        return delegate.open();
    }

    @Override
    public void send(OutboxRecord record, Message<?> message) {
        delegate.send(record, message);
    }

    @Override
    public boolean hasRoomFor(OutboxRecord record) {
        return delegate.hasRoomFor(record);
    }

    @Override
    public Uni<Void> abort() {
        return delegate.abort();
    }

    @Override
    public Uni<Void> close() {
        return delegate.close();
    }

    @Identifier("kafka-transactional-crash-after-commit")
    @ApplicationScoped
    public static class Factory implements OutboxDelivery.Factory {

        @Inject
        @Identifier("kafka-transactional")
        OutboxDelivery.Factory kafkaFactory;

        @Override
        public OutboxDelivery create(OutboxDeliveryContext context) {
            return new CrashAfterCommitDelivery(kafkaFactory.create(context), context, crashes, 1);
        }
    }

    /** Crashes after the second commit: the first one opens the delivery before the test holds a transaction. */
    @Identifier("kafka-transactional-crash-after-commit-lso")
    @ApplicationScoped
    public static class LsoFactory implements OutboxDelivery.Factory {

        @Inject
        @Identifier("kafka-transactional")
        OutboxDelivery.Factory kafkaFactory;

        @Override
        public OutboxDelivery create(OutboxDeliveryContext context) {
            return new CrashAfterCommitDelivery(kafkaFactory.create(context), context, lsoCrashes, 2);
        }
    }
}
