package io.quarkiverse.messaging.outbox.it.jdbc.orm;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Default;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.transaction.TransactionManager;
import jakarta.transaction.TransactionSynchronizationRegistry;
import jakarta.transaction.Transactional;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.agroal.api.AgroalDataSource;
import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkiverse.messaging.outbox.hibernate.orm.HibernateOrmOutboxStore;
import io.quarkiverse.messaging.outbox.hibernate.orm.HibernateOrmOutboxStoreFactory;
import io.quarkiverse.messaging.outbox.jdbc.JdbcDialect;
import io.quarkiverse.messaging.outbox.jdbc.JdbcOutboxStore;
import io.quarkiverse.messaging.outbox.jdbc.JdbcOutboxTables;
import io.quarkiverse.messaging.outbox.spi.ClaimRequest;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkiverse.messaging.outbox.spi.OutboxStoreContext;
import io.quarkiverse.messaging.outbox.spi.OutboxWrite;
import io.quarkiverse.messaging.outbox.spi.OutboxWriter;
import io.quarkus.narayana.jta.QuarkusTransaction;
import io.quarkus.test.QuarkusExtensionTest;

/**
 * The JDBC store next to Hibernate ORM and its outbox store, on one datasource. Runs on PostgreSQL, and on MySQL
 * through the system property the second Surefire execution sets.
 */
public class JdbcStoreWithHibernateOrmTest {

    static final String JDBC_CHANNEL = "jdbc-orders";
    static final String ORM_CHANNEL = "orm-orders";

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Order.class, Service.class))
            .overrideConfigKey("mp.messaging.outgoing." + JDBC_CHANNEL + ".connector", "outbox-write-only")
            .overrideConfigKey("mp.messaging.outgoing." + JDBC_CHANNEL + ".outbox.store", "jdbc")
            .overrideConfigKey("mp.messaging.outgoing." + JDBC_CHANNEL + ".outbox.relay.enabled", "false")
            .overrideConfigKey("mp.messaging.outgoing." + ORM_CHANNEL + ".connector", "outbox-write-only")
            .overrideConfigKey("mp.messaging.outgoing." + ORM_CHANNEL + ".outbox.relay.enabled", "false")
            .overrideConfigKey("quarkus.hibernate-orm.schema-management.strategy", "drop-and-create")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql");

    @Inject
    Service service;

    @Inject
    Instance<OutboxWriter.Factory> factories;

    @BeforeEach
    void clean() {
        service.deleteAll();
    }

    @Test
    void theHibernateStoreStaysTheDefault() {
        assertThat(factories.select(Default.Literal.INSTANCE).get())
                .isInstanceOf(HibernateOrmOutboxStoreFactory.class);
    }

    @Test
    void theJdbcStoreWritesOnTheConnectionHibernateUses() {
        Visibility seen = service.persistOrderAndSend("o-1");

        // Uncommitted: only the transaction's own connection sees the row.
        assertThat(seen.fromHibernate()).isEqualTo(1);
        assertThat(seen.fromAnotherTransaction()).isZero();
        assertThat(service.outboxRows(JDBC_CHANNEL)).isEqualTo(1);
        assertThat(service.orders()).isEqualTo(1);
    }

    @Test
    void aRollbackDiscardsTheEntityAndTheRecord() {
        assertThatThrownBy(() -> service.persistOrderSendAndRollBack("o-2")).hasMessage("roll back");

        assertThat(service.outboxRows(JDBC_CHANNEL)).isZero();
        assertThat(service.orders()).isZero();
    }

    @Test
    void eachStoreRelaysTheRowsTheOtherWrote() {
        OutboxStore orm = service.hibernateStore();
        OutboxStore jdbc = service.jdbcStore();

        OutboxRecord fromOrm = service.write(orm, "k-orm", "from-orm");
        OutboxRecord fromJdbc = service.write(jdbc, "k-jdbc", "from-jdbc");

        // The JDBC store claims both, the second one with its own SQL, and reads the ORM store's row as written.
        List<OutboxRecord> claimedByJdbc = jdbc.claim(new ClaimRequest(10, Duration.ofSeconds(30), true, Set.of()))
                .await().indefinitely();
        assertThat(claimedByJdbc).extracting(OutboxRecord::getId).containsExactly(fromOrm.getId(), fromJdbc.getId());
        assertSameRow(claimedByJdbc.get(0), fromOrm);
        jdbc.release(claimedByJdbc).await().indefinitely();

        // And the Hibernate store reads the JDBC store's row as written.
        List<OutboxRecord> claimedByOrm = orm.claim(new ClaimRequest(10, Duration.ofSeconds(30), true, Set.of()))
                .await().indefinitely();
        assertThat(claimedByOrm).extracting(OutboxRecord::getId).containsExactly(fromOrm.getId(), fromJdbc.getId());
        assertSameRow(claimedByOrm.get(1), fromJdbc);

        // Settled by the other store.
        orm.delivered(claimedByOrm.get(1), false).await().indefinitely();
        jdbc.delivered(claimedByOrm.get(0), true).await().indefinitely();
        assertThat(service.outboxRows(ORM_CHANNEL)).isEqualTo(1);
        assertThat(orm.stats().await().indefinitely().pending()).isZero();
    }

    private static void assertSameRow(OutboxRecord read, OutboxRecord written) {
        assertThat(read.getMsgKey()).isEqualTo(written.getMsgKey());
        assertThat(read.getPayload()).isEqualTo(written.getPayload());
        assertThat(read.getPayloadType()).isEqualTo(written.getPayloadType());
        assertThat(read.getHeaders()).isEqualTo(written.getHeaders());
        assertThat(read.getCreatedAt()).isNotNull();
        assertThat(read.getNextAttemptAt()).isNotNull();
        assertThat(Duration.between(read.getCreatedAt(), java.time.Instant.now()).abs())
                .isLessThan(Duration.ofMinutes(1));
    }

    public record Visibility(long fromHibernate, long fromAnotherTransaction) {
    }

    @Entity(name = "TestOrder")
    @Table(name = "test_order")
    public static class Order {
        @Id
        @GeneratedValue
        public Long id;
        public String name;
    }

    @ApplicationScoped
    public static class Service {

        @Inject
        @Channel(JDBC_CHANNEL)
        OutboxEmitter<String> jdbcEmitter;

        @Inject
        @Channel(ORM_CHANNEL)
        OutboxEmitter<String> ormEmitter;

        @Inject
        SessionFactory sessionFactory;

        @Inject
        AgroalDataSource dataSource;

        @Inject
        JdbcOutboxTables tables;

        @Inject
        TransactionSynchronizationRegistry txRegistry;

        @Inject
        TransactionManager transactionManager;

        @Transactional
        public Visibility persistOrderAndSend(String name) {
            Order order = new Order();
            order.name = name;
            sessionFactory.getCurrentSession().persist(order);
            sessionFactory.getCurrentSession().flush();
            jdbcEmitter.sendAndAwait(name);

            long fromHibernate = sessionFactory.getCurrentSession()
                    .createNativeQuery("select count(*) from outbox_record where channel = :channel", Long.class)
                    .setParameter("channel", JDBC_CHANNEL)
                    .getSingleResult();
            long fromAnother = QuarkusTransaction.requiringNew().call(() -> outboxRows(JDBC_CHANNEL));
            return new Visibility(fromHibernate, fromAnother);
        }

        @Transactional
        public void persistOrderSendAndRollBack(String name) {
            Order order = new Order();
            order.name = name;
            sessionFactory.getCurrentSession().persist(order);
            jdbcEmitter.sendAndAwait(name);
            throw new IllegalStateException("roll back");
        }

        @Transactional
        public OutboxRecord write(OutboxStore store, String key, String payload) {
            OutboxRecord record = new OutboxRecord();
            record.setId(UUID.randomUUID());
            record.setChannel(ORM_CHANNEL);
            record.setMsgKey(key);
            record.setPayload(payload.getBytes());
            record.setPayloadType("java.lang.String");
            record.setHeaders(new java.util.LinkedHashMap<>(Map.of("trace", "t-1", "attempt", 3)));
            record.setStatus(OutboxRecord.STATUS_PENDING);
            store.write(OutboxWrite.of(record)).await().indefinitely();
            return record;
        }

        public OutboxStore hibernateStore() {
            return new HibernateOrmOutboxStore(sessionFactory, txRegistry,
                    new OutboxStoreContext(ORM_CHANNEL, null, "relay"), Clock.systemUTC(), true);
        }

        public OutboxStore jdbcStore() {
            JdbcDialect dialect;
            try (Connection connection = dataSource.getConnection()) {
                dialect = JdbcDialect.forProduct(connection.getMetaData().getDatabaseProductName()).orElseThrow();
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
            return new JdbcOutboxStore(dataSource, dialect, tables, txRegistry, transactionManager,
                    new OutboxStoreContext(ORM_CHANNEL, null, "relay"), Clock.systemUTC(), true, false);
        }

        public long outboxRows(String channel) {
            try (Connection connection = dataSource.getConnection();
                    var statement = connection.prepareStatement("select count(*) from outbox_record where channel = ?")) {
                statement.setString(1, channel);
                try (var rs = statement.executeQuery()) {
                    rs.next();
                    return rs.getLong(1);
                }
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        }

        @Transactional
        public long orders() {
            return sessionFactory.getCurrentSession()
                    .createSelectionQuery("select count(*) from TestOrder", Long.class)
                    .getSingleResult();
        }

        @Transactional
        public void deleteAll() {
            sessionFactory.getCurrentSession().createMutationQuery("delete from OutboxRecordEntity").executeUpdate();
            sessionFactory.getCurrentSession()
                    .createMutationQuery("delete from TestOrder").executeUpdate();
        }
    }
}
