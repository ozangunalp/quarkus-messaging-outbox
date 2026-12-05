package io.quarkiverse.messaging.outbox.it.reactive;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import jakarta.inject.Inject;

import org.hibernate.reactive.mutiny.Mutiny;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkiverse.messaging.outbox.spi.ClaimRequest;
import io.quarkiverse.messaging.outbox.spi.HoldingWriter;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkiverse.messaging.outbox.spi.OutboxStoreContext;
import io.quarkiverse.messaging.outbox.spi.OutboxWrite;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle;
import io.smallrye.common.annotation.Identifier;
import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;

/**
 * The {@link HoldingWriter} methods of the Hibernate Reactive store: {@code endHold}, {@code renewHolds}, and holds
 * surviving a lease takeover. The same cases as {@code HibernateOrmStoreTest} s25 to s29.
 */
@QuarkusTest
public class ReactiveHoldingStoreTest {

    private static final String CHANNEL = "holding-store-test";
    private static final String HOLDER = HoldingWriter.HOLDER_PREFIX + "a";
    private static final ClaimRequest CLAIM_ALL = new ClaimRequest(100, Duration.ofSeconds(30), false, Set.of());
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @Inject
    @Identifier("hibernate-reactive")
    OutboxStore.Factory factory;

    @Inject
    Mutiny.SessionFactory sf;

    @Inject
    Vertx vertx;

    @BeforeEach
    void clean() {
        onContext(() -> sf.withTransaction(s -> s
                .createMutationQuery("delete from OutboxRecordEntity where channel = :channel")
                .setParameter("channel", CHANNEL).executeUpdate()
                .chain(() -> s.createMutationQuery("delete from OutboxLeaseEntity where channel = :channel")
                        .setParameter("channel", CHANNEL).executeUpdate())));
    }

    @Test
    void aHeldRecordIsNotClaimed_andEndingTheHoldOnAnAckDeletesIt() {
        OutboxStore store = store("relay-1");
        OutboxRecord held = persist(store, "held", HOLDER, Instant.now().plusSeconds(30));

        assertThat(await(store.claim(CLAIM_ALL))).isEmpty();

        assertThat(await(holding(store).endHold(held.getSeq(), HOLDER, true, false))).isTrue();
        assertThat(find(held.getId())).isNull();
        // Ending it again finds nothing.
        assertThat(await(holding(store).endHold(held.getSeq(), HOLDER, true, false))).isFalse();
    }

    @Test
    void endingTheHoldOnANackReleasesTheRecordToTheRelay() {
        OutboxStore store = store("relay-1");
        OutboxRecord held = persist(store, "held", HOLDER, Instant.now().plusSeconds(30));

        assertThat(await(holding(store).endHold(held.getSeq(), HOLDER, false, false))).isTrue();

        assertThat(await(store.claim(CLAIM_ALL))).extracting(OutboxRecord::getId).containsExactly(held.getId());
    }

    @Test
    void endingTheHoldOnAnAckWithKeepMarksTheRecordSent() {
        OutboxStore store = store("relay-1");
        OutboxRecord held = persist(store, "held", HOLDER, Instant.now().plusSeconds(30));

        assertThat(await(holding(store).endHold(held.getSeq(), HOLDER, true, true))).isTrue();

        Row row = find(held.getId());
        assertThat(row.status()).isEqualTo(OutboxRecord.STATUS_SENT);
        assertThat(row.claimedBy()).isNull();
    }

    @Test
    void anotherHolderOrAnExpiredHoldMatchesNothing() {
        OutboxStore store = store("relay-1");
        OutboxRecord live = persist(store, "live", HOLDER, Instant.now().plusSeconds(30));
        OutboxRecord expired = persist(store, "expired", HOLDER, Instant.now().minusSeconds(1));

        String other = HoldingWriter.HOLDER_PREFIX + "b";
        assertThat(await(holding(store).endHold(live.getSeq(), other, true, false))).isFalse();
        assertThat(await(holding(store).endHold(expired.getSeq(), HOLDER, true, false))).isFalse();
        assertThat(find(live.getId())).isNotNull();
        // The expired hold is the relay's now.
        assertThat(await(store.claim(CLAIM_ALL))).extracting(OutboxRecord::getId).containsExactly(expired.getId());
    }

    @Test
    void renewHoldsExtendsOnlyTheHoldersClaims() {
        OutboxStore store = store("relay-1");
        Instant soon = Instant.now().plusSeconds(5);
        OutboxRecord mine = persist(store, "mine", HOLDER, soon);
        OutboxRecord theirs = persist(store, "theirs", HoldingWriter.HOLDER_PREFIX + "b", soon);

        await(holding(store).renewHolds(List.of(mine.getSeq(), theirs.getSeq()), HOLDER, Duration.ofMinutes(5)));

        assertThat(find(mine.getId()).claimedUntil()).isAfter(Instant.now().plusSeconds(60));
        assertThat(find(theirs.getId()).claimedUntil()).isBefore(Instant.now().plusSeconds(60));
    }

    @Test
    void takingTheLeaseClearsRelayClaimsButLeavesHolds() {
        OutboxStore previousOwner = store("relay-old");
        persist(previousOwner, "claimed", null, null);
        List<OutboxRecord> claimed = await(previousOwner.claim(CLAIM_ALL));
        assertThat(claimed).hasSize(1);
        OutboxRecord held = persist(previousOwner, "held", HOLDER, Instant.now().plusSeconds(30));

        OutboxStore newOwner = store("relay-new");
        assertThat(await(newOwner.acquireLease(Duration.ofSeconds(30)))).isTrue();

        assertThat(find(claimed.get(0).getId()).claimedBy()).isNull();
        assertThat(find(held.getId()).claimedBy()).isEqualTo(HOLDER);
    }

    private OutboxStore store(String relayId) {
        return factory.create(new OutboxStoreContext(CHANNEL, null, relayId));
    }

    private static HoldingWriter holding(OutboxStore store) {
        return (HoldingWriter) store;
    }

    /** Writes a record through the store, in a transaction of the caller, as the emitter does. */
    private OutboxRecord persist(OutboxStore store, String payload, String claimedBy, Instant claimedUntil) {
        OutboxRecord record = new OutboxRecord();
        record.setId(UUID.randomUUID());
        record.setChannel(CHANNEL);
        record.setPayload(payload.getBytes(StandardCharsets.UTF_8));
        record.setPayloadType(String.class.getName());
        record.setStatus(OutboxRecord.STATUS_PENDING);
        record.setClaimedBy(claimedBy);
        record.setClaimedUntil(claimedUntil);
        onContext(() -> sf.withTransaction(s -> store.write(OutboxWrite.of(record, () -> {
        }))));
        assertThat(record.getSeq()).as("persist sets the seq").isPositive();
        return record;
    }

    record Row(int status, String claimedBy, Instant claimedUntil) {
    }

    private Row find(UUID id) {
        Object[] row = onContext(() -> sf.withSession(s -> s.createQuery(
                "select e.status, e.claimedBy, e.claimedUntil from OutboxRecordEntity e where e.outboxId = :id",
                Object[].class)
                .setParameter("id", id)
                .getSingleResultOrNull()));
        return row == null ? null : new Row((Integer) row[0], (String) row[1], (Instant) row[2]);
    }

    private static <T> T await(Uni<T> uni) {
        return uni.await().atMost(TIMEOUT);
    }

    /** Runs Hibernate Reactive work on a Vert.x context of its own, as the store does. */
    private <T> T onContext(Supplier<Uni<T>> work) {
        Context ctx = VertxContext.createNewDuplicatedContext(vertx.getOrCreateContext());
        VertxContextSafetyToggle.setContextSafe(ctx, true);
        return await(Uni.createFrom().<T> deferred(work::get).runSubscriptionOn(cmd -> ctx.runOnContext(v -> cmd.run())));
    }
}
