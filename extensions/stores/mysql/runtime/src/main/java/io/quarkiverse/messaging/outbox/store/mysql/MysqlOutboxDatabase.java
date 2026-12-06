package io.quarkiverse.messaging.outbox.store.mysql;

import java.util.List;
import java.util.Set;

import jakarta.inject.Singleton;

import io.quarkiverse.messaging.outbox.store.sql.DatabaseKinds;
import io.quarkiverse.messaging.outbox.store.sql.OutboxDatabase;

/**
 * MySQL: no native lock. {@code GET_LOCK} belongs to the connection, not the transaction, and there is no safe place to
 * release it, so locked writes use the lock table, as an InnoDB table: its row locks live until the transaction ends.
 */
@Singleton
public class MysqlOutboxDatabase implements OutboxDatabase {

    @Override
    public Set<String> dbKinds() {
        return Set.of(DatabaseKinds.MYSQL);
    }

    @Override
    public List<String> createLockTable(String table) {
        return List.of("create table " + table + " (slot integer not null, primary key (slot)) engine = InnoDB");
    }
}
