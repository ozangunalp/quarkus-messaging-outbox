package io.quarkiverse.messaging.outbox.jdbc.test;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Set;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.messaging.outbox.spi.ClaimRequest;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkus.test.QuarkusExtensionTest;

/** Renamed tables, created at startup by {@code create-tables}, with the index and constraint renamed too. */
public class JdbcCustomTableNameTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(JdbcTestService.class, CollectorConnector.class,
                    SimpleStringMapper.class))
            .overrideConfigKey("mp.messaging.outgoing.test-channel.connector", "test-collector")
            .overrideConfigKey("mp.messaging.outgoing.test-channel.outbox.relay.enabled", "false")
            .overrideConfigKey("quarkus.messaging-outbox.table-name", "orders_outbox")
            .overrideConfigKey("quarkus.messaging-outbox.lease-table-name", "orders_outbox_lease")
            .overrideConfigKey("quarkus.messaging-outbox.jdbc.create-tables", "true")
            .overrideConfigKey("quarkus.datasource.db-kind", "postgresql");

    @Inject
    JdbcTestService service;

    @Test
    void theStoreUsesTheRenamedTables() {
        service.deleteAll();
        OutboxStore store = service.createStore();
        service.persistWithKey(store, "k", "renamed");

        assertThat(service.count("select count(*) from orders_outbox", null)).isEqualTo(1);
        List<OutboxRecord> claimed = store.claim(new ClaimRequest(10, Duration.ofSeconds(30), true, Set.of()))
                .await().indefinitely();
        assertThat(claimed).extracting(r -> new String(r.getPayload())).containsExactly("renamed");
        assertThat(store.acquireLease(Duration.ofSeconds(30)).await().indefinitely()).isTrue();
        assertThat(service.count("select count(*) from orders_outbox_lease", null)).isEqualTo(1);
    }
}
