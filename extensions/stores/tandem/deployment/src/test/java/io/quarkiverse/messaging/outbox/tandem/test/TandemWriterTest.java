package io.quarkiverse.messaging.outbox.tandem.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import com.codingful.tandem.core.BucketHash;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.exception.DuplicateSeqException;
import com.codingful.tandem.jdbc.JdbcOutboxRepository;

import io.agroal.api.AgroalDataSource;
import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkiverse.messaging.outbox.OutboxMetadata;
import io.quarkiverse.messaging.outbox.tandem.TandemMetadata;
import io.quarkiverse.messaging.outbox.tandem.test.TandemRows.Row;
import io.quarkus.narayana.jta.QuarkusTransaction;
import io.quarkus.test.QuarkusExtensionTest;

/** Sends through {@code OutboxEmitter} on channels whose store is {@code tandem}, and reads the rows written. */
public class TandemWriterTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = TandemRows.extensionTest(Sender.class, OrderPlaced.class)
            .overrideConfigKey("mp.messaging.outgoing.orders.connector", "outbox-write-only")
            .overrideConfigKey("mp.messaging.outgoing.orders.outbox.store", "tandem")
            .overrideConfigKey("mp.messaging.outgoing.orders.outbox.tandem.aggregate-type", "Order")
            .overrideConfigKey("mp.messaging.outgoing.orders.outbox.tandem.type", "com.example.OrderPlaced")
            .overrideConfigKey("mp.messaging.outgoing.plain.connector", "outbox-write-only")
            .overrideConfigKey("mp.messaging.outgoing.plain.outbox.store", "tandem")
            .overrideConfigKey("mp.messaging.outgoing.plain.outbox.locked-write", "false")
            // A channel relayed by this extension's own store, in the same transactions
            .overrideConfigKey("mp.messaging.outgoing.ours.connector", "outbox-write-only")
            .overrideConfigKey("mp.messaging.outgoing.ours.outbox.store", "hibernate-orm")
            .overrideConfigKey("mp.messaging.outgoing.ours.outbox.relay.enabled", "false");

    @Inject
    Sender sender;

    @Inject
    TandemRows rows;

    @Inject
    AgroalDataSource dataSource;

    @BeforeEach
    void clear() {
        rows.clear();
        rows.update("DELETE FROM outbox_record");
    }

    @Test
    void aKeyedSendWritesOneRow() {
        sender.orders(Message.of(new OrderPlaced("o-1", 42), Metadata.of(OutboxMetadata.withKey("o-1"))));

        assertThat(rows.all()).singleElement().satisfies(row -> {
            assertThat(row.aggregateId()).isEqualTo("o-1");
            assertThat(row.aggregateType()).isEqualTo("Order");
            assertThat(row.type()).isEqualTo("com.example.OrderPlaced");
            assertThat(row.bucket()).isEqualTo(BucketHash.bucketFor("o-1", 256));
            assertThat(row.seq()).as("unsequenced").isNull();
            assertThat(row.payload().get("orderId").asText()).isEqualTo("o-1");
            assertThat(row.payload().get("amount").asInt()).isEqualTo(42);
            assertThat(row.headers()).containsExactly(java.util.Map.entry("content-type", "application/json"));
            assertThat(row.correlationId()).isNull();
            assertThat(row.status()).as("pending, for Tandem's relay").isZero();
        });
    }

    @Test
    void theRowIsTheOneTandemsOwnWriteSideWrites() {
        OrderPlaced event = new OrderPlaced("o-2", 7);
        sender.orders(Message.of(event, Metadata.of(OutboxMetadata.withKey("o-2"), TandemMetadata.withSeq(3))));

        JdbcOutboxRepository plain = new JdbcOutboxRepository(dataSource, 256);
        QuarkusTransaction.requiringNew().run(() -> plain.insert(OutboxMessage.builder()
                .aggregateId("o-2-plain")
                .aggregateType("Order")
                .type("com.example.OrderPlaced")
                .seq(3)
                .lockedWrite()
                .payload("{\"orderId\":\"o-2\",\"amount\":7}".getBytes(StandardCharsets.UTF_8))
                .contentType("application/json")
                .build()));

        Row ours = rows.all().get(0);
        Row theirs = rows.all().get(1);
        assertThat(ours).usingRecursiveComparison()
                .ignoringFields("id", "aggregateId", "bucket")
                .isEqualTo(theirs);
        assertThat(ours.bucket()).isEqualTo(BucketHash.bucketFor("o-2", 256));
    }

    @Test
    void anUnkeyedSendGetsARandomAggregateId_andTheChannelNameAsAggregateType() {
        sender.plain(Message.of(new OrderPlaced("o-3", 1)));
        sender.plain(Message.of(new OrderPlaced("o-4", 1)));

        assertThat(rows.all()).hasSize(2).allSatisfy(row -> {
            assertThat(UUID.fromString(row.aggregateId())).isNotNull();
            assertThat(row.aggregateType()).isEqualTo("plain");
            assertThat(row.type()).isNull();
            assertThat(row.seq()).isNull();
        });
        assertThat(rows.all().get(0).aggregateId()).isNotEqualTo(rows.all().get(1).aggregateId());
    }

    @Test
    void tandemMetadataOverridesTheChannelsSettings() {
        sender.orders(Message.of(new OrderPlaced("o-5", 1), Metadata.of(OutboxMetadata.withKey("o-5"),
                TandemMetadata.withAggregateType("Invoice").type("com.example.InvoiceIssued").seq(12))));

        assertThat(rows.all()).singleElement().satisfies(row -> {
            assertThat(row.aggregateType()).isEqualTo("Invoice");
            assertThat(row.type()).isEqualTo("com.example.InvoiceIssued");
            assertThat(row.seq()).isEqualTo(12L);
        });
    }

    @Test
    void aRolledBackTransactionLeavesNoRow() {
        assertThatThrownBy(() -> sender.ordersThenFail(new OrderPlaced("o-6", 1)))
                .hasMessageContaining("rolled back on purpose");

        assertThat(rows.all()).isEmpty();
    }

    @Test
    void aSendOutsideATransactionFails() {
        assertThatThrownBy(() -> sender.ordersWithoutTransaction(new OrderPlaced("o-7", 1)))
                .hasMessageContaining("No active transaction")
                .hasMessageContaining("'orders'");
        assertThat(rows.all()).isEmpty();
    }

    @Test
    void aDuplicateSeqFailsTheSend() {
        sender.orders(Message.of(new OrderPlaced("o-8", 1),
                Metadata.of(OutboxMetadata.withKey("o-8"), TandemMetadata.withSeq(1))));

        assertThatThrownBy(() -> sender.orders(Message.of(new OrderPlaced("o-8", 2),
                Metadata.of(OutboxMetadata.withKey("o-8"), TandemMetadata.withSeq(1)))))
                .isInstanceOf(DuplicateSeqException.class);
        assertThat(rows.all()).hasSize(1);
    }

    @Test
    void anIdSetByTheApplicationFailsTheSend() {
        assertThatThrownBy(() -> sender.orders(Message.of(new OrderPlaced("o-9", 1),
                Metadata.of(OutboxMetadata.withId(UUID.randomUUID(), "o-9")))))
                .hasMessageContaining("assigns the outbox ID itself");
    }

    @Test
    void aPayloadThatIsNotJsonFailsTheSend() {
        // The Jackson mapper stores a String as it is, and the payload column is jsonb.
        assertThatThrownBy(() -> sender.plainText("not json"))
                .hasMessageContaining("SQLState 22P02");
        assertThat(rows.all()).isEmpty();
    }

    @Test
    void oneTransactionWritesBothStores_orNeither() {
        sender.both(new OrderPlaced("o-10", 1), false);
        assertThat(rows.all()).hasSize(1);
        assertThat(rows.count("SELECT count(*) FROM outbox_record")).isEqualTo(1);

        assertThatThrownBy(() -> sender.both(new OrderPlaced("o-11", 1), true))
                .hasMessageContaining("rolled back on purpose");
        assertThat(rows.all()).hasSize(1);
        assertThat(rows.count("SELECT count(*) FROM outbox_record")).isEqualTo(1);
    }

    public record OrderPlaced(String orderId, int amount) {
    }

    @ApplicationScoped
    public static class Sender {

        @Inject
        @Channel("orders")
        OutboxEmitter<OrderPlaced> orders;

        @Inject
        @Channel("plain")
        OutboxEmitter<Object> plain;

        @Inject
        @Channel("ours")
        OutboxEmitter<OrderPlaced> ours;

        @Transactional
        void orders(Message<OrderPlaced> message) {
            orders.sendMessageAndAwait(message);
        }

        @Transactional
        void plain(Message<OrderPlaced> message) {
            plain.sendMessageAndAwait(message);
        }

        @Transactional
        void plainText(String text) {
            plain.sendAndAwait(text);
        }

        @Transactional
        void ordersThenFail(OrderPlaced event) {
            orders.sendAndAwait(event.orderId(), event);
            throw new IllegalStateException("rolled back on purpose");
        }

        void ordersWithoutTransaction(OrderPlaced event) {
            orders.sendAndAwait(event.orderId(), event);
        }

        @Transactional
        void both(OrderPlaced event, boolean fail) {
            orders.sendAndAwait(event.orderId(), event);
            ours.sendAndAwait(event.orderId(), event);
            if (fail) {
                throw new IllegalStateException("rolled back on purpose");
            }
        }
    }
}
