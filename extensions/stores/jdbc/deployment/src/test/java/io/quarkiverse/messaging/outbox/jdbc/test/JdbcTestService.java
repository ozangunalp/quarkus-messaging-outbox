package io.quarkiverse.messaging.outbox.jdbc.test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.UUID;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.TransactionManager;
import jakarta.transaction.TransactionSynchronizationRegistry;
import jakarta.transaction.Transactional;

import org.eclipse.microprofile.reactive.messaging.Channel;

import io.agroal.api.AgroalDataSource;
import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkiverse.messaging.outbox.jdbc.JdbcDialect;
import io.quarkiverse.messaging.outbox.jdbc.JdbcOutboxStore;
import io.quarkiverse.messaging.outbox.jdbc.JdbcOutboxTables;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkiverse.messaging.outbox.spi.OutboxStoreContext;
import io.quarkiverse.messaging.outbox.spi.OutboxWrite;

/** Creates JDBC stores on the default datasource, writes records in JTA transactions, and reads rows back. */
@ApplicationScoped
public class JdbcTestService {

    public static final String CHANNEL = "test-channel";

    @Inject
    AgroalDataSource dataSource;

    @Inject
    JdbcOutboxTables tables;

    @Inject
    TransactionSynchronizationRegistry txRegistry;

    @Inject
    TransactionManager transactionManager;

    /** Creates the channel's store at startup, which creates the tables with create-tables. */
    @Inject
    @Channel(CHANNEL)
    OutboxEmitter<String> emitter;

    private volatile JdbcDialect dialect;

    public JdbcDialect dialect() {
        if (dialect == null) {
            try (Connection connection = dataSource.getConnection()) {
                dialect = JdbcDialect.forProduct(connection.getMetaData().getDatabaseProductName()).orElseThrow();
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        }
        return dialect;
    }

    public OutboxStore createStore() {
        return createStoreWithId("test-relay");
    }

    public OutboxStore createStoreWithId(String relayId) {
        return store(relayId, true, false);
    }

    public OutboxStore createStoreRemovingAfterInsert() {
        return store("test-relay", true, true);
    }

    public OutboxStore createStoreNotRequiringTransaction() {
        return store("test-relay", false, false);
    }

    private OutboxStore store(String relayId, boolean requireTransaction, boolean removeAfterInsert) {
        return new JdbcOutboxStore(dataSource, dialect(), tables, txRegistry, transactionManager,
                new OutboxStoreContext(CHANNEL, null, relayId), Clock.systemUTC(), requireTransaction,
                removeAfterInsert);
    }

    public static OutboxRecord record(String key, String payload) {
        OutboxRecord record = new OutboxRecord();
        record.setId(UUID.randomUUID());
        record.setChannel(CHANNEL);
        record.setMsgKey(key);
        record.setPayload(payload.getBytes());
        record.setPayloadType("java.lang.String");
        record.setStatus(OutboxRecord.STATUS_PENDING);
        return record;
    }

    @Transactional
    public void persistInTransaction(OutboxStore store, String payload) {
        persistInTransaction(store, payload, () -> {
        });
    }

    @Transactional
    public void persistInTransaction(OutboxStore store, String payload, Runnable afterCommit) {
        store.write(OutboxWrite.of(record(null, payload), afterCommit)).await().indefinitely();
    }

    @Transactional
    public void persistWithKey(OutboxStore store, String key, String payload) {
        store.write(OutboxWrite.of(record(key, payload))).await().indefinitely();
    }

    @Transactional
    public void persistThenRollback(OutboxStore store, String payload, Runnable afterCommit) {
        store.write(OutboxWrite.of(record(null, payload), afterCommit)).await().indefinitely();
        throw new RuntimeException("forced rollback");
    }

    public void persistWithoutTransaction(OutboxStore store, String payload) {
        store.write(OutboxWrite.of(record(null, payload))).await().indefinitely();
    }

    /**
     * Writes a record, then fails a statement of the same transaction. The failure leaves as a runtime exception,
     * so the transaction rolls back: {@code @Transactional} commits on a checked one, and MySQL, unlike PostgreSQL,
     * still commits a transaction after a failed statement.
     */
    @Transactional
    public void persistThenFailAStatement(OutboxStore store, String payload) {
        store.write(OutboxWrite.of(record(null, payload))).await().indefinitely();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "insert into " + tables.leaseTable() + " (channel, owner, expires_at) values (?, null, null)")) {
            statement.setString(1, "x");
            statement.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    @Transactional
    public OutboxRecord persistHeld(OutboxStore store, String payload, String holder, Instant until) {
        OutboxRecord record = record(null, payload);
        record.setClaimedBy(holder);
        record.setClaimedUntil(until);
        store.write(OutboxWrite.of(record)).await().indefinitely();
        return record;
    }

    /** The row with this outbox id, or {@code null}. */
    public OutboxRecord findRecord(UUID outboxId) {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "select * from " + tables.recordTable() + " where outbox_id = ?")) {
            dialect().setUuid(statement, 1, outboxId);
            try (ResultSet rs = statement.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                OutboxRecord record = new OutboxRecord();
                record.setSeq(rs.getLong("seq"));
                record.setId(dialect().getUuid(rs, "outbox_id"));
                record.setMsgKey(rs.getString("msg_key"));
                record.setPayload(rs.getBytes("payload"));
                record.setStatus(rs.getInt("status"));
                record.setAttempts(rs.getInt("attempts"));
                record.setClaimedBy(rs.getString("claimed_by"));
                record.setClaimedUntil(dialect().getInstant(rs, "claimed_until"));
                record.setCreatedAt(dialect().getInstant(rs, "created_at"));
                record.setLastError(rs.getString("last_error"));
                return record;
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    public long count(String sql, Instant now) {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            if (now != null) {
                dialect().setInstant(statement, 1, now);
            }
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    public long countRecords() {
        return count("select count(*) from " + tables.recordTable(), null);
    }

    public boolean leaseExpired() {
        return count("select count(*) from " + tables.leaseTable() + " where expires_at >= ?", Instant.now()) == 0;
    }

    public boolean allClaimsExpired() {
        return count("select count(*) from " + tables.recordTable() + " where claimed_until >= ?", Instant.now()) == 0;
    }

    public void deleteAll() {
        try (Connection connection = dataSource.getConnection()) {
            connection.createStatement().executeUpdate("delete from " + tables.recordTable());
            connection.createStatement().executeUpdate("delete from " + tables.leaseTable());
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
