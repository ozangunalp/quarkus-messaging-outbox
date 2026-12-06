package io.quarkiverse.messaging.outbox.it.tandem;

public record OrderEvent(String orderId, int amount) {
}
