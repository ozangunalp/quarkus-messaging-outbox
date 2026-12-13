package io.quarkiverse.messaging.outbox.jdbc.test;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.agroal.api.AgroalDataSource;
import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkus.agroal.DataSource;
import io.quarkus.test.QuarkusExtensionTest;

/** {@code outbox.datasource} puts a channel's records on a named datasource. */
public class JdbcNamedDatasourceTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Sender.class, CollectorConnector.class))
            .overrideConfigKey("mp.messaging.outgoing.events.connector", "test-collector")
            .overrideConfigKey("mp.messaging.outgoing.events.outbox.datasource", "events")
            .overrideConfigKey("mp.messaging.outgoing.events.outbox.relay.enabled", "false")
            .overrideConfigKey("quarkus.messaging-outbox.jdbc.create-tables", "true")
            .overrideConfigKey("quarkus.datasource.events.db-kind", "postgresql");

    @Inject
    Sender sender;

    @Inject
    @DataSource("events")
    AgroalDataSource events;

    @Test
    void recordsGoToTheNamedDatasource() throws SQLException {
        long before;
        try (Connection connection = events.getConnection();
                ResultSet rs = connection.createStatement()
                        .executeQuery("select count(*) from outbox_record where channel = 'events'")) {
            rs.next();
            before = rs.getLong(1);
        }
        sender.send("hello");
        try (Connection connection = events.getConnection();
                ResultSet rs = connection.createStatement()
                        .executeQuery("select count(*) from outbox_record where channel = 'events'")) {
            rs.next();
            assertThat(rs.getLong(1)).isEqualTo(before + 1);
        }
    }

    @ApplicationScoped
    public static class Sender {

        @Inject
        @Channel("events")
        OutboxEmitter<String> emitter;

        @Transactional
        public void send(String payload) {
            emitter.sendAndAwait(payload);
        }
    }
}
