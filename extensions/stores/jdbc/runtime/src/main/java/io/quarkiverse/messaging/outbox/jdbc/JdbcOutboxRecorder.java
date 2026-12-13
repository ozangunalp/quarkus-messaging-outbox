package io.quarkiverse.messaging.outbox.jdbc;

import java.util.function.Supplier;

import io.quarkus.runtime.annotations.Recorder;

@Recorder
public class JdbcOutboxRecorder {

    public Supplier<JdbcOutboxTables> tables(String recordTable, String leaseTable) {
        return () -> new JdbcOutboxTables(recordTable, leaseTable);
    }
}
