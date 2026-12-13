package io.quarkiverse.messaging.outbox.jdbc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import javax.sql.DataSource;

import jakarta.transaction.RollbackException;
import jakarta.transaction.Status;
import jakarta.transaction.Synchronization;
import jakarta.transaction.SystemException;
import jakarta.transaction.TransactionManager;
import jakarta.transaction.TransactionSynchronizationRegistry;

import org.jboss.logging.Logger;

import io.quarkiverse.messaging.outbox.spi.ClaimRequest;
import io.quarkiverse.messaging.outbox.spi.HoldingWriter;
import io.quarkiverse.messaging.outbox.spi.LeaseLostException;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.spi.OutboxStats;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkiverse.messaging.outbox.spi.OutboxStoreContext;
import io.quarkiverse.messaging.outbox.spi.OutboxWrite;
import io.quarkiverse.messaging.outbox.store.sql.KeyLock;
import io.quarkiverse.messaging.outbox.store.sql.LockKeys;
import io.quarkus.runtime.BlockingOperationControl;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.vertx.core.json.JsonObject;

/**
 * An outbox store on a JDBC datasource, without Hibernate. It uses the same tables, and writes the same values, as
 * the Hibernate stores.
 * <p>
 * {@link #write} joins the caller's JTA transaction: the Agroal datasource enlists the connection, and hands the
 * same connection to every user of the datasource in that transaction, Hibernate ORM included. The relay's
 * operations run in local transactions of their own, on a worker thread.
 */
public class JdbcOutboxStore implements OutboxStore, HoldingWriter {

    private static final Logger log = Logger.getLogger(JdbcOutboxStore.class);

    /** Length of {@code last_error}. The error message is truncated to it. */
    public static final int LAST_ERROR_LENGTH = 1000;

    static final String COLUMNS = "seq, outbox_id, channel, msg_key, payload, payload_type, headers, status, attempts,"
            + " next_attempt_at, claimed_by, claimed_until, created_at, last_error";

    private final DataSource dataSource;
    private final JdbcDialect dialect;
    private final String recordTable;
    private final String leaseTable;
    private final TransactionSynchronizationRegistry txRegistry;
    private final TransactionManager transactionManager;
    private final OutboxStoreContext context;
    private final Clock clock;
    private final boolean requireTransaction;
    private final boolean removeAfterInsert;
    private final KeyLock keyLock;
    private final String ordering;

    /**
     * @param transactionManager registers the synchronization of optimistic mode; {@code null} disables
     *        {@link #hookCommit}
     * @param removeAfterInsert delete the record in the transaction that writes it, for an external change data
     *        capture relay ({@code outbox.remove-after-insert})
     */
    public JdbcOutboxStore(DataSource dataSource, JdbcDialect dialect, JdbcOutboxTables tables,
            TransactionSynchronizationRegistry txRegistry, TransactionManager transactionManager,
            OutboxStoreContext context, Clock clock, boolean requireTransaction, boolean removeAfterInsert) {
        this(dataSource, dialect, tables, txRegistry, transactionManager, context, clock, requireTransaction,
                removeAfterInsert, null, null);
    }

    /**
     * @param keyLock the lock of locked writes ({@code outbox.locked-write}), taken before each insert of a record
     *        with a scope; {@code null} when the channel doesn't lock
     * @param ordering the channel's {@code outbox.ordering}, which gives the scope of a record
     */
    public JdbcOutboxStore(DataSource dataSource, JdbcDialect dialect, JdbcOutboxTables tables,
            TransactionSynchronizationRegistry txRegistry, TransactionManager transactionManager,
            OutboxStoreContext context, Clock clock, boolean requireTransaction, boolean removeAfterInsert,
            KeyLock keyLock, String ordering) {
        this.dataSource = dataSource;
        this.dialect = dialect;
        this.recordTable = tables.recordTable();
        this.leaseTable = tables.leaseTable();
        this.txRegistry = txRegistry;
        this.transactionManager = transactionManager;
        this.context = context;
        this.clock = clock;
        this.requireTransaction = requireTransaction;
        this.removeAfterInsert = removeAfterInsert;
        this.keyLock = keyLock;
        this.ordering = ordering;
    }

    @Override
    public Set<Feature> features() {
        // The rollback handler of optimistic mode runs from the commit hook, which needs the transaction manager.
        return transactionManager != null
                ? EnumSet.of(Feature.COMMIT_HOOK, Feature.REMOVE_AFTER_INSERT, Feature.LOCKED_WRITE)
                : EnumSet.of(Feature.REMOVE_AFTER_INSERT, Feature.LOCKED_WRITE);
    }

    public JdbcDialect dialect() {
        return dialect;
    }

    // ---- Write side ----

    @Override
    public Uni<Void> write(OutboxWrite write) {
        OutboxRecord record = write.record();
        Runnable afterCommit = write.afterCommit();
        return Uni.createFrom().<Void> deferred(() -> {
            int txStatus = txRegistry.getTransactionStatus();
            if (txStatus == Status.STATUS_ACTIVE) {
                // Must run on the caller's thread: that is where the transaction lives.
                writeInCallerTransaction(record);
                registerAfterCommit(afterCommit);
                return Uni.createFrom().voidItem();
            }
            if (requireTransaction) {
                return Uni.createFrom().failure(new IllegalStateException(
                        "No active transaction. OutboxEmitter.send() requires a transaction on channel '"
                                + context.getChannel() + "'"));
            }
            Uni<Void> own = Uni.createFrom().<Void> item(() -> {
                inLocalTransaction("write", connection -> {
                    insert(connection, record);
                    return null;
                });
                afterCommit.run();
                return null;
            });
            // An optimistic write can follow an outcome that arrives on a connector's event loop, where JDBC
            // must not run.
            return BlockingOperationControl.isBlockingAllowed()
                    ? own
                    : own.runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
        });
    }

    private void registerAfterCommit(Runnable afterCommit) {
        txRegistry.registerInterposedSynchronization(new Synchronization() {
            @Override
            public void beforeCompletion() {
            }

            @Override
            public void afterCompletion(int status) {
                if (status == Status.STATUS_COMMITTED) {
                    afterCommit.run();
                }
            }
        });
    }

    /** Inserts the record on the connection the datasource enlisted in the caller's transaction. */
    private void writeInCallerTransaction(OutboxRecord record) {
        try (Connection connection = dataSource.getConnection()) {
            insert(connection, record);
        } catch (SQLException e) {
            throw failure("write", e);
        }
    }

    private void insert(Connection connection, OutboxRecord record) throws SQLException {
        lock(connection, record);
        Instant now = clock.instant();
        String sql = "insert into " + recordTable + " (outbox_id, channel, msg_key, payload, payload_type, headers,"
                + " status, attempts, next_attempt_at, claimed_by, claimed_until, created_at)"
                + " values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        long seq;
        try (PreparedStatement statement = connection.prepareStatement(sql, new String[] { "seq" })) {
            dialect.setUuid(statement, 1, record.getId() != null ? record.getId() : UUID.randomUUID());
            statement.setString(2, record.getChannel());
            statement.setString(3, record.getMsgKey());
            if (record.getPayload() == null) {
                statement.setNull(4, Types.VARBINARY);
            } else {
                statement.setBytes(4, record.getPayload());
            }
            statement.setString(5, record.getPayloadType());
            statement.setString(6, encodeHeaders(record.getHeaders()));
            statement.setInt(7, record.getStatus());
            statement.setInt(8, record.getAttempts());
            dialect.setInstant(statement, 9, record.getNextAttemptAt() != null ? record.getNextAttemptAt() : now);
            statement.setString(10, record.getClaimedBy());
            dialect.setInstant(statement, 11, record.getClaimedUntil());
            dialect.setInstant(statement, 12, now);
            statement.executeUpdate();
            try (ResultSet keys = statement.getGeneratedKeys()) {
                if (!keys.next()) {
                    throw new SQLException("The insert into " + recordTable + " returned no seq");
                }
                seq = keys.getLong(1);
            }
        }
        record.setSeq(seq);
        if (removeAfterInsert) {
            // Both the insert and the delete reach the transaction log, where the change data capture relay reads
            // the insert.
            try (PreparedStatement statement = connection.prepareStatement(
                    "delete from " + recordTable + " where seq = ?")) {
                statement.setLong(1, seq);
                statement.executeUpdate();
            }
        }
    }

    /**
     * Takes the lock of locked writes on the record's scope, on the connection and in the transaction of the insert
     * that follows: a writer of the same scope then waits until this transaction ends, so it inserts, and draws its
     * {@code seq}, after this one commits.
     */
    private void lock(Connection connection, OutboxRecord record) throws SQLException {
        if (keyLock == null) {
            return;
        }
        String scope = LockKeys.scope(ordering, record.getMsgKey());
        if (scope != null) {
            keyLock.lock(connection, LockKeys.hash(context.getChannel(), scope));
        }
    }

    /**
     * Registers a plain synchronization with the transaction manager, not an interposed one through the registry.
     * Plain synchronizations run their {@code beforeCompletion} before interposed ones, where Hibernate ORM flushes
     * its session: a record written here commits with the rest of the transaction.
     */
    @Override
    public boolean hookCommit(CommitHook hook) {
        if (transactionManager == null) {
            return false;
        }
        int status = txRegistry.getTransactionStatus();
        if (status == Status.STATUS_NO_TRANSACTION) {
            if (requireTransaction) {
                throw new IllegalStateException("No active transaction. OutboxEmitter.send() requires a transaction"
                        + " on channel '" + context.getChannel() + "'");
            }
            return false;
        }
        if (status != Status.STATUS_ACTIVE) {
            throw new IllegalStateException("The transaction is not active (status " + status
                    + "): OutboxEmitter.send() cannot send on channel '" + context.getChannel() + "'");
        }
        try {
            transactionManager.getTransaction().registerSynchronization(new Synchronization() {
                @Override
                public void beforeCompletion() {
                    OutboxRecord record = hook.beforeCommit();
                    if (record != null) {
                        writeInCallerTransaction(record);
                    }
                }

                @Override
                public void afterCompletion(int status) {
                    hook.afterCompletion(status == Status.STATUS_COMMITTED);
                }
            });
        } catch (RollbackException | SystemException e) {
            throw new IllegalStateException(
                    "Cannot hook into the transaction on channel '" + context.getChannel() + "'", e);
        }
        return true;
    }

    @Override
    public Uni<Void> renewHolds(Collection<Long> seqs, String holder, Duration hold) {
        if (seqs.isEmpty()) {
            return Uni.createFrom().voidItem();
        }
        return relay("renewHolds", connection -> {
            update(connection, "update " + recordTable + " set claimed_until = ? where seq in " + in(seqs.size())
                    + " and claimed_by = ?", statement -> {
                        int i = 1;
                        dialect.setInstant(statement, i++, clock.instant().plus(hold));
                        for (long seq : seqs) {
                            statement.setLong(i++, seq);
                        }
                        statement.setString(i, holder);
                    });
            return null;
        });
    }

    @Override
    public Uni<Boolean> endHold(long seq, String holder, boolean delivered, boolean keep) {
        String where = " where seq = ? and claimed_by = ? and claimed_until > ?";
        String sql = delivered && !keep
                ? "delete from " + recordTable + where
                : delivered
                        ? "update " + recordTable + " set status = " + OutboxRecord.STATUS_SENT
                                + ", claimed_by = null, claimed_until = null" + where
                        : "update " + recordTable + " set claimed_by = null, claimed_until = null" + where;
        return relay("endHold", connection -> update(connection, sql, statement -> {
            statement.setLong(1, seq);
            statement.setString(2, holder);
            dialect.setInstant(statement, 3, clock.instant());
        }) > 0);
    }

    // ---- Relay side ----

    @Override
    public Uni<List<OutboxRecord>> claim(ClaimRequest request) {
        return relay("claim", connection -> {
            // Locks the lease row, if the channel has one, until the claim commits: a relay that lost the lease
            // cannot claim, and a relay taking it over waits for this claim before clearing claims.
            checkLeaseOwnership(connection, true);
            Instant now = clock.instant();
            StringBuilder sql = new StringBuilder("select ").append(COLUMNS).append(" from ").append(recordTable)
                    .append(" where channel = ? and status = ? and (claimed_until is null or claimed_until < ?)");
            if (request.dueOnly()) {
                sql.append(" and (next_attempt_at is null or next_attempt_at <= ?)");
            }
            List<String> excluded = new ArrayList<>(request.excludedKeys());
            if (!excluded.isEmpty()) {
                sql.append(" and (msg_key is null or msg_key not in ").append(in(excluded.size())).append(')');
            }
            // Concurrent claimers lock disjoint rows and never wait.
            sql.append(" order by seq limit ? for update skip locked");

            List<OutboxRecord> records = new ArrayList<>();
            try (PreparedStatement statement = connection.prepareStatement(sql.toString())) {
                int i = 1;
                statement.setString(i++, context.getChannel());
                statement.setInt(i++, OutboxRecord.STATUS_PENDING);
                dialect.setInstant(statement, i++, now);
                if (request.dueOnly()) {
                    dialect.setInstant(statement, i++, now);
                }
                for (String key : excluded) {
                    statement.setString(i++, key);
                }
                statement.setInt(i, request.max());
                try (ResultSet resultSet = statement.executeQuery()) {
                    while (resultSet.next()) {
                        records.add(read(resultSet));
                    }
                }
            }
            if (records.isEmpty()) {
                return records;
            }

            Instant claimedUntil = now.plus(request.lease());
            update(connection, "update " + recordTable + " set claimed_by = ?, claimed_until = ? where seq in "
                    + in(records.size()), statement -> {
                        int i = 1;
                        statement.setString(i++, context.getRelayInstanceId());
                        dialect.setInstant(statement, i++, claimedUntil);
                        for (OutboxRecord record : records) {
                            statement.setLong(i++, record.getSeq());
                        }
                    });
            for (OutboxRecord record : records) {
                record.setClaimedBy(context.getRelayInstanceId());
                record.setClaimedUntil(claimedUntil);
            }
            return records;
        });
    }

    @Override
    public Uni<Void> delivered(OutboxRecord record, boolean keep) {
        String sql = keep
                ? "update " + recordTable + " set status = " + OutboxRecord.STATUS_SENT
                        + ", claimed_by = null, claimed_until = null where outbox_id = ?"
                : "delete from " + recordTable + " where outbox_id = ?";
        return relay("delivered", connection -> {
            checkLeaseOwnership(connection, false);
            update(connection, sql, statement -> dialect.setUuid(statement, 1, record.getId()));
            return null;
        });
    }

    @Override
    public Uni<Void> delivered(Collection<Long> seqs, boolean keep) {
        if (seqs.isEmpty()) {
            return Uni.createFrom().voidItem();
        }
        String sql = keep
                ? "update " + recordTable + " set status = " + OutboxRecord.STATUS_SENT
                        + ", claimed_by = null, claimed_until = null where seq in " + in(seqs.size())
                : "delete from " + recordTable + " where seq in " + in(seqs.size());
        return relay("delivered", connection -> {
            checkLeaseOwnership(connection, false);
            update(connection, sql, statement -> {
                int i = 1;
                for (long seq : seqs) {
                    statement.setLong(i++, seq);
                }
            });
            return null;
        });
    }

    @Override
    public Uni<Void> retry(OutboxRecord record, Instant nextAttempt, Throwable failure) {
        return relay("retry", connection -> {
            checkLeaseOwnership(connection, false);
            update(connection, "update " + recordTable + " set attempts = ?, next_attempt_at = ?, last_error = ?"
                    + " where outbox_id = ?", statement -> {
                        statement.setInt(1, record.getAttempts());
                        dialect.setInstant(statement, 2, nextAttempt);
                        statement.setString(3, errorOf(failure));
                        dialect.setUuid(statement, 4, record.getId());
                    });
            return null;
        });
    }

    @Override
    public Uni<Void> park(OutboxRecord record, Throwable failure) {
        return relay("park", connection -> {
            checkLeaseOwnership(connection, false);
            update(connection, "update " + recordTable + " set status = " + OutboxRecord.STATUS_FAILED
                    + ", attempts = ?, last_error = ?, claimed_by = null, claimed_until = null where outbox_id = ?",
                    statement -> {
                        statement.setInt(1, record.getAttempts());
                        statement.setString(2, errorOf(failure));
                        dialect.setUuid(statement, 3, record.getId());
                    });
            return null;
        });
    }

    @Override
    public Uni<Void> release(List<OutboxRecord> records) {
        return relay("release", connection -> {
            checkLeaseOwnership(connection, false);
            if (!records.isEmpty()) {
                update(connection, "update " + recordTable + " set claimed_by = null, claimed_until = null"
                        + " where outbox_id in " + in(records.size()), statement -> {
                            int i = 1;
                            for (OutboxRecord record : records) {
                                dialect.setUuid(statement, i++, record.getId());
                            }
                        });
            }
            return null;
        });
    }

    @Override
    public Uni<Void> renewClaims(List<UUID> recordIds, Duration lease) {
        if (recordIds.isEmpty()) {
            return Uni.createFrom().voidItem();
        }
        return relay("renewClaims", connection -> {
            update(connection, "update " + recordTable + " set claimed_until = ? where outbox_id in "
                    + in(recordIds.size()) + " and claimed_by = ?", statement -> {
                        int i = 1;
                        dialect.setInstant(statement, i++, clock.instant().plus(lease));
                        for (UUID id : recordIds) {
                            dialect.setUuid(statement, i++, id);
                        }
                        statement.setString(i, context.getRelayInstanceId());
                    });
            return null;
        });
    }

    @Override
    public Uni<Boolean> acquireLease(Duration lease) {
        return relay("acquireLease", connection -> holdLease(connection, lease, true));
    }

    @Override
    public Uni<Boolean> renewLease(Duration lease) {
        return relay("renewLease", connection -> holdLease(connection, lease, false));
    }

    @Override
    public Uni<Void> releaseLease() {
        return relay("releaseLease", connection -> {
            update(connection, "delete from " + leaseTable + " where channel = ? and owner = ?", statement -> {
                statement.setString(1, context.getChannel());
                statement.setString(2, context.getRelayInstanceId());
            });
            return null;
        });
    }

    /** Acquires or renews the channel lease. Acquiring clears the relay claims on the channel's pending records. */
    private boolean holdLease(Connection connection, Duration lease, boolean acquire) throws SQLException {
        String channel = context.getChannel();
        String owner = context.getRelayInstanceId();
        Instant now = clock.instant();
        Instant expiresAt = now.plus(lease);

        int updated = update(connection, "update " + leaseTable + " set owner = ?, expires_at = ?"
                + " where channel = ? and (owner = ? or expires_at < ?)", statement -> {
                    statement.setString(1, owner);
                    dialect.setInstant(statement, 2, expiresAt);
                    statement.setString(3, channel);
                    statement.setString(4, owner);
                    dialect.setInstant(statement, 5, now);
                });
        if (updated > 0) {
            if (acquire) {
                clearClaims(connection);
            }
            return true;
        }

        // No row matched: another owner holds a valid lease, or no lease row exists yet.
        // Check first, so that instances on standby do not fail an insert at every renewal.
        long existing;
        try (PreparedStatement statement = connection.prepareStatement(
                "select count(*) from " + leaseTable + " where channel = ?")) {
            statement.setString(1, channel);
            try (ResultSet resultSet = statement.executeQuery()) {
                resultSet.next();
                existing = resultSet.getLong(1);
            }
        }
        if (existing > 0) {
            return false;
        }
        // Only a real race fails the insert: another instance inserted the row since the check.
        try {
            update(connection, "insert into " + leaseTable + " (channel, owner, expires_at) values (?, ?, ?)",
                    statement -> {
                        statement.setString(1, channel);
                        statement.setString(2, owner);
                        dialect.setInstant(statement, 3, expiresAt);
                    });
        } catch (SQLException insertFailure) {
            // PostgreSQL aborts the transaction on a failed statement: start again from a clean one.
            connection.rollback();
            log.debugf(insertFailure, "Lost the race for the lease of channel '%s'", channel);
            return false;
        }
        if (acquire) {
            clearClaims(connection);
        }
        return true;
    }

    /** Clears the claims on the channel's pending records, for a relay that has just acquired the lease. */
    private void clearClaims(Connection connection) throws SQLException {
        update(connection, "update " + recordTable + " set claimed_by = null, claimed_until = null"
                + " where channel = ? and status = ? and claimed_by is not null"
                // Holds belong to an optimistic emitter, not to a relay.
                + " and claimed_by not like ?", statement -> {
                    statement.setString(1, context.getChannel());
                    statement.setInt(2, OutboxRecord.STATUS_PENDING);
                    statement.setString(3, HoldingWriter.HOLDER_PREFIX + "%");
                });
    }

    /**
     * Fails with {@link LeaseLostException} when the channel's lease row names another relay. With {@code lock},
     * the row is locked in share mode until the transaction ends.
     */
    private void checkLeaseOwnership(Connection connection, boolean lock) throws SQLException {
        String owner = null;
        try (PreparedStatement statement = connection.prepareStatement(
                "select owner from " + leaseTable + " where channel = ?" + (lock ? " for share" : ""))) {
            statement.setString(1, context.getChannel());
            try (ResultSet resultSet = statement.executeQuery()) {
                if (resultSet.next()) {
                    owner = resultSet.getString(1);
                }
            }
        }
        if (owner != null && !context.getRelayInstanceId().equals(owner)) {
            log.warnf("Lease lost on channel '%s': held by '%s', not by '%s'",
                    context.getChannel(), owner, context.getRelayInstanceId());
            throw new LeaseLostException("Lease for channel '" + context.getChannel() + "' is held by '" + owner
                    + "', not by '" + context.getRelayInstanceId() + "'");
        }
    }

    @Override
    public Uni<OutboxStats> stats() {
        return relay("stats", connection -> {
            long pending = 0;
            long failed = 0;
            Instant oldest = null;
            try (PreparedStatement statement = connection.prepareStatement(
                    "select status, count(*), min(created_at) as oldest from " + recordTable
                            + " where channel = ? and status in (?, ?) group by status")) {
                statement.setString(1, context.getChannel());
                statement.setInt(2, OutboxRecord.STATUS_PENDING);
                statement.setInt(3, OutboxRecord.STATUS_FAILED);
                try (ResultSet resultSet = statement.executeQuery()) {
                    while (resultSet.next()) {
                        if (resultSet.getInt(1) == OutboxRecord.STATUS_PENDING) {
                            pending = resultSet.getLong(2);
                            oldest = dialect.getInstant(resultSet, "oldest");
                        } else {
                            failed = resultSet.getLong(2);
                        }
                    }
                }
            }
            Duration oldestAge = oldest == null ? Duration.ZERO : Duration.between(oldest, clock.instant());
            return new OutboxStats(pending, failed, oldestAge.isNegative() ? Duration.ZERO : oldestAge);
        });
    }

    @Override
    public Uni<Integer> purge(Instant sentBefore) {
        return relay("purge", connection -> update(connection, "delete from " + recordTable
                + " where channel = ? and status = ? and created_at < ?", statement -> {
                    statement.setString(1, context.getChannel());
                    statement.setInt(2, OutboxRecord.STATUS_SENT);
                    dialect.setInstant(statement, 3, sentBefore);
                }));
    }

    // ---- Helpers ----

    @FunctionalInterface
    interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

    @FunctionalInterface
    interface Binder {
        void bind(PreparedStatement statement) throws SQLException;
    }

    /** Runs the work in a local transaction of its own, on a worker thread. */
    private <T> Uni<T> relay(String operation, Work<T> work) {
        return Uni.createFrom().item(() -> inLocalTransaction(operation, work))
                .runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    private <T> T inLocalTransaction(String operation, Work<T> work) {
        try (Connection connection = dataSource.getConnection()) {
            boolean autoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                T result = work.run(connection);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error e) {
                rollbackQuietly(connection, e);
                throw e;
            } finally {
                connection.setAutoCommit(autoCommit);
            }
        } catch (SQLException e) {
            throw failure(operation, e);
        }
    }

    private static void rollbackQuietly(Connection connection, Throwable cause) {
        try {
            connection.rollback();
        } catch (SQLException e) {
            cause.addSuppressed(e);
        }
    }

    private static int update(Connection connection, String sql, Binder binder) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            return statement.executeUpdate();
        }
    }

    /** {@code (?, ?, …)} with {@code count} placeholders. */
    static String in(int count) {
        StringBuilder sb = new StringBuilder(count * 3 + 2).append('(');
        for (int i = 0; i < count; i++) {
            sb.append(i == 0 ? "?" : ", ?");
        }
        return sb.append(')').toString();
    }

    private OutboxRecord read(ResultSet resultSet) throws SQLException {
        OutboxRecord record = new OutboxRecord();
        record.setSeq(resultSet.getLong("seq"));
        record.setId(dialect.getUuid(resultSet, "outbox_id"));
        record.setChannel(resultSet.getString("channel"));
        record.setMsgKey(resultSet.getString("msg_key"));
        record.setPayload(resultSet.getBytes("payload"));
        record.setPayloadType(resultSet.getString("payload_type"));
        record.setHeaders(decodeHeaders(resultSet.getString("headers")));
        record.setStatus(resultSet.getInt("status"));
        record.setAttempts(resultSet.getInt("attempts"));
        record.setNextAttemptAt(dialect.getInstant(resultSet, "next_attempt_at"));
        record.setClaimedBy(resultSet.getString("claimed_by"));
        record.setClaimedUntil(dialect.getInstant(resultSet, "claimed_until"));
        record.setCreatedAt(dialect.getInstant(resultSet, "created_at"));
        record.setLastError(resultSet.getString("last_error"));
        return record;
    }

    /** The encoding of the Hibernate stores' {@code JsonMapConverter}: JSON, or {@code null} when empty. */
    static String encodeHeaders(Map<String, Object> headers) {
        return headers == null || headers.isEmpty() ? null : new JsonObject(headers).encode();
    }

    static Map<String, Object> decodeHeaders(String json) {
        return json == null || json.isEmpty() ? null : new JsonObject(json).getMap();
    }

    private static String errorOf(Throwable failure) {
        if (failure == null) {
            return null;
        }
        String message = failure.getMessage();
        return message != null && message.length() > LAST_ERROR_LENGTH ? message.substring(0, LAST_ERROR_LENGTH) : message;
    }

    private JdbcOutboxException failure(String operation, SQLException cause) {
        return new JdbcOutboxException("The JDBC outbox store failed to " + operation + " on channel '"
                + context.getChannel() + "': " + cause.getMessage(), cause);
    }
}
