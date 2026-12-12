package io.quarkiverse.messaging.outbox.test;

import jakarta.enterprise.context.ApplicationScoped;

import io.quarkiverse.messaging.outbox.spi.OutboxDelivery;
import io.quarkiverse.messaging.outbox.spi.OutboxDeliveryContext;
import io.smallrye.common.annotation.Identifier;

/**
 * A delivery selected with {@code outbox.relay.delivery=test-batched}, for the startup validation tests: startup
 * fails before any delivery is created.
 */
@Identifier("test-batched")
@ApplicationScoped
public class TestBatchedDeliveryFactory implements OutboxDelivery.Factory {

    @Override
    public OutboxDelivery create(OutboxDeliveryContext context) {
        throw new UnsupportedOperationException("should not be called in validation tests");
    }
}
