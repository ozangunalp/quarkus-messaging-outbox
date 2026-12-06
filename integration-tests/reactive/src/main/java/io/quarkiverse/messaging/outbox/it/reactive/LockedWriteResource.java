package io.quarkiverse.messaging.outbox.it.reactive;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.QueryParam;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.hibernate.reactive.mutiny.Mutiny;

import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;

/**
 * Locked writes with Hibernate Reactive: {@code /hold} sends in a transaction and keeps it open until {@code /release};
 * {@code /send} sends in a transaction of its own.
 */
@Path("/locked")
@ApplicationScoped
public class LockedWriteResource {

    @Inject
    @Channel("locked-events")
    OutboxEmitter<String> locked;

    @Inject
    @Channel("locked-table-events")
    OutboxEmitter<String> lockedTable;

    @Inject
    Mutiny.SessionFactory sf;

    private final Map<String, CompletableFuture<Void>> releases = new ConcurrentHashMap<>();
    private final Map<String, Boolean> sent = new ConcurrentHashMap<>();

    private OutboxEmitter<String> emitter(String channel) {
        return "locked-table-events".equals(channel) ? lockedTable : locked;
    }

    @POST
    @Path("/hold")
    public Uni<Void> hold(@QueryParam("channel") String channel, @QueryParam("key") String key,
            @QueryParam("payload") String payload) {
        CompletableFuture<Void> release = releases.computeIfAbsent(payload, p -> new CompletableFuture<>());
        return sf.withTransaction(session -> {
            Context context = Vertx.currentContext();
            return emitter(channel).send(key, payload)
                    .invoke(() -> sent.put(payload, true))
                    // Back on the session's context once released: the session must not move to another thread.
                    .chain(() -> Uni.createFrom().completionStage(release)
                            .emitOn(command -> context.runOnContext(ignored -> command.run())));
        });
    }

    @GET
    @Path("/sent")
    public boolean sent(@QueryParam("payload") String payload) {
        return sent.getOrDefault(payload, false);
    }

    @POST
    @Path("/release")
    public void release(@QueryParam("payload") String payload) {
        releases.computeIfAbsent(payload, p -> new CompletableFuture<>()).complete(null);
    }

    @POST
    @Path("/send")
    public Uni<Void> send(@QueryParam("channel") String channel, @QueryParam("key") String key,
            @QueryParam("payload") String payload) {
        return sf.withTransaction(session -> emitter(channel).send(key, payload));
    }

    @GET
    @Path("/payloads")
    public Uni<List<String>> payloads(@QueryParam("channel") String channel) {
        return sf.withSession(session -> session
                .createNativeQuery("select payload from outbox_record where channel = ?1 order by seq")
                .setParameter(1, channel)
                .getResultList()
                .map(rows -> rows.stream().map(row -> new String((byte[]) row)).toList()));
    }

    @GET
    @Path("/advisory-locks")
    public Uni<Long> advisoryLocks() {
        return sf.withSession(session -> session
                .createNativeQuery("select count(*) from pg_locks where locktype = 'advisory' and objsubid = 2")
                .getSingleResult()
                .map(count -> ((Number) count).longValue()));
    }

    @GET
    @Path("/lock-table-rows")
    public Uni<Long> lockTableRows() {
        return sf.withSession(session -> session.createNativeQuery("select count(*) from outbox_key_lock")
                .getSingleResult()
                .map(count -> ((Number) count).longValue()));
    }

    @DELETE
    public Uni<Void> clear() {
        releases.clear();
        sent.clear();
        return sf.withTransaction(session -> session
                .createNativeQuery("delete from outbox_record where channel like 'locked%'")
                .executeUpdate()
                .replaceWithVoid());
    }
}
