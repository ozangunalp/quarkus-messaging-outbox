package io.quarkiverse.messaging.outbox.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.spi.Connector;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.messaging.outbox.OptimisticRollbackHandler;
import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.store.persistence.OutboxRecordEntity;
import io.quarkus.test.QuarkusExtensionTest;
import io.smallrye.common.annotation.Identifier;
import io.smallrye.reactive.messaging.connector.OutboundConnector;

/**
 * Optimistic mode with Hibernate ORM and Narayana: the decision taken at the commit, the held record, and the
 * rollback handler.
 */
public class OutboxOptimisticModeTest {

    private static final String CHANNEL = "optimistic-channel";

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Sender.class, TestConnector.class, RecordingHandler.class))
            .overrideConfigKey("mp.messaging.outgoing." + CHANNEL + ".connector", "optimistic-test")
            .overrideConfigKey("mp.messaging.outgoing." + CHANNEL + ".outbox.mode", "optimistic")
            .overrideConfigKey("mp.messaging.outgoing." + CHANNEL + ".outbox.optimistic.rollback-handler", "recording")
            .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql");

    @Inject
    Sender sender;

    @Inject
    @Any
    TestConnector connector;

    @Inject
    @Identifier("recording")
    RecordingHandler handler;

    @BeforeEach
    void reset() {
        connector.reset(TestConnector.Mode.ACK);
        sender.deleteAll();
        handler.ids().clear();
    }

    @Test
    void ackedBeforeTheCommit_noRecordIsWritten() {
        sender.sendInTransaction("acked");

        assertThat(sender.rows()).isEmpty();
        // Nothing for the relay to send again.
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(connector.delivered()).containsExactly("acked"));
    }

    @Test
    void nackedBeforeTheCommit_theRelaySendsTheRecord() {
        connector.reset(TestConnector.Mode.NACK_FIRST);
        sender.sendInTransaction("nacked");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(connector.received()).containsExactly("nacked");
            assertThat(sender.rows()).isEmpty();
        });
        assertThat(connector.delivered()).containsExactly("nacked", "nacked");
    }

    @Test
    void noOutcomeAtTheCommit_theRecordIsHeld_andTheAckDeletesIt() {
        connector.reset(TestConnector.Mode.HOLD);
        sender.sendInTransaction("held");

        List<OutboxRecordEntity> rows = sender.rows();
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getClaimedBy()).startsWith("hold-");
        // The relay leaves a held record alone.
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(3))
                .untilAsserted(() -> assertThat(connector.delivered()).containsExactly("held"));

        connector.ackHeld();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(sender.rows()).isEmpty());
        assertThat(connector.delivered()).containsExactly("held");
    }

    @Test
    void noOutcomeAtTheCommit_thenANack_theRelaySendsTheRecord() {
        connector.reset(TestConnector.Mode.HOLD);
        sender.sendInTransaction("late-nack");
        assertThat(sender.rows()).hasSize(1);

        connector.mode(TestConnector.Mode.ACK);
        connector.nackHeld();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(connector.received()).containsExactly("late-nack");
            assertThat(sender.rows()).isEmpty();
        });
    }

    @Test
    void rolledBackAfterTheAck_theRollbackHandlerIsCalled() {
        assertThatThrownBy(() -> sender.sendAndRollBack("rolled-back")).isInstanceOf(RollBack.class);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(handler.ids()).hasSize(1));
        assertThat(connector.received()).containsExactly("rolled-back");
        assertThat(sender.rows()).isEmpty();
    }

    @Test
    void withoutATransaction_anAckWritesNoRecord() {
        sender.sendWithoutTransaction("no-tx");

        assertThat(sender.rows()).isEmpty();
        assertThat(connector.received()).containsExactly("no-tx");
    }

    @Test
    void withoutATransaction_noOutcomeWritesTheRecordHeld() {
        connector.reset(TestConnector.Mode.HOLD);
        sender.sendWithoutTransaction("no-tx-held");

        assertThat(sender.rows()).singleElement()
                .satisfies(row -> assertThat(row.getClaimedBy()).startsWith("hold-"));
        connector.ackHeld();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(sender.rows()).isEmpty());
    }

    public static class RollBack extends RuntimeException {
        RollBack() {
            super("roll back");
        }
    }

    @ApplicationScoped
    public static class Sender {

        @Inject
        @Channel(CHANNEL)
        OutboxEmitter<String> emitter;

        @Inject
        SessionFactory sessionFactory;

        @Transactional
        public void sendInTransaction(String payload) {
            emitter.sendAndAwait(payload);
        }

        @Transactional
        public void sendAndRollBack(String payload) {
            emitter.sendAndAwait(payload);
            throw new RollBack();
        }

        public void sendWithoutTransaction(String payload) {
            emitter.sendAndAwait(payload);
        }

        @Transactional
        public List<OutboxRecordEntity> rows() {
            return sessionFactory.getCurrentSession()
                    .createQuery("from OutboxRecordEntity e where e.channel = :channel", OutboxRecordEntity.class)
                    .setParameter("channel", CHANNEL)
                    .getResultList();
        }

        @Transactional
        public void deleteAll() {
            sessionFactory.getCurrentSession()
                    .createMutationQuery("delete from OutboxRecordEntity").executeUpdate();
        }
    }

    @ApplicationScoped
    @Identifier("recording")
    public static class RecordingHandler implements OptimisticRollbackHandler {

        private final Set<UUID> ids = ConcurrentHashMap.newKeySet();

        Set<UUID> ids() {
            return ids;
        }

        @Override
        public void onRollback(OutboxRecord record, Message<?> message) {
            ids.add(record.getId());
        }
    }

    @ApplicationScoped
    @Connector("optimistic-test")
    public static class TestConnector implements OutboundConnector {

        enum Mode {
            /** Acks every message. */
            ACK,
            /** Nacks the first delivery of a payload, and acks the next ones. */
            NACK_FIRST,
            /** Keeps the messages without an outcome, until {@link #ackHeld()} or {@link #nackHeld()}. */
            HOLD
        }

        // The tests inject a client proxy: they must go through the methods, never read these fields.
        private volatile Mode mode = Mode.ACK;
        /** Every delivery, direct or by the relay. */
        private final List<String> delivered = new CopyOnWriteArrayList<>();
        /** The acked deliveries. */
        private final List<String> received = new CopyOnWriteArrayList<>();
        private final List<Message<?>> held = new CopyOnWriteArrayList<>();
        private final Set<String> nacked = ConcurrentHashMap.newKeySet();

        List<String> delivered() {
            return delivered;
        }

        List<String> received() {
            return received;
        }

        void mode(Mode mode) {
            this.mode = mode;
        }

        void reset(Mode mode) {
            this.mode = mode;
            delivered.clear();
            received.clear();
            held.clear();
            nacked.clear();
        }

        void ackHeld() {
            for (Message<?> message : held) {
                received.add(String.valueOf(message.getPayload()));
                message.ack();
            }
            held.clear();
        }

        void nackHeld() {
            for (Message<?> message : held) {
                message.nack(new RuntimeException("late failure"));
            }
            held.clear();
        }

        @Override
        public java.util.concurrent.Flow.Subscriber<? extends Message<?>> getSubscriber(Config config) {
            return new java.util.concurrent.Flow.Subscriber<>() {
                @Override
                public void onSubscribe(java.util.concurrent.Flow.Subscription s) {
                    s.request(Long.MAX_VALUE);
                }

                @Override
                public void onNext(Message<?> message) {
                    String payload = String.valueOf(message.getPayload());
                    delivered.add(payload);
                    switch (mode) {
                        case HOLD -> held.add(message);
                        case NACK_FIRST -> {
                            if (nacked.add(payload)) {
                                message.nack(new RuntimeException("broker down"));
                            } else {
                                received.add(payload);
                                message.ack();
                            }
                        }
                        default -> {
                            received.add(payload);
                            message.ack();
                        }
                    }
                }

                @Override
                public void onError(Throwable throwable) {
                }

                @Override
                public void onComplete() {
                }
            };
        }
    }
}
