package io.quarkiverse.messaging.outbox.jdbc;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

@ConfigMapping(prefix = "quarkus.messaging-outbox.jdbc")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface JdbcOutboxConfig {

    /**
     * Whether the JDBC store creates the outbox tables at startup when the record table is missing, with the
     * documented DDL for the database. Meant for development and tests: in production, create the tables with
     * your migrations.
     */
    @WithDefault("false")
    boolean createTables();
}
