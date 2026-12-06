package io.quarkiverse.messaging.outbox.jdbc;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Default;

/**
 * Makes the JDBC store the default store, for channels without {@code outbox.store}. The deployment processor
 * registers it only when no Hibernate store is installed: those stay the default otherwise.
 */
@ApplicationScoped
@Default
public class JdbcDefaultOutboxStoreFactory extends JdbcOutboxStoreFactory {
}
