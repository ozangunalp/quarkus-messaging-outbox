package io.quarkiverse.messaging.outbox.it.reactive;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.QueryParam;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.hibernate.reactive.mutiny.Mutiny;

import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.smallrye.mutiny.Uni;

/**
 * Optimistic mode with Hibernate Reactive: there is no commit hook, so {@code send()} waits {@code ack-wait} and
 * decides in the caller's transaction. The connector hands each message here, and it is acked, nacked or kept, as
 * the test sets it.
 */
@Path("/optimistic")
@ApplicationScoped
public class OptimisticReactiveResource {

    static final String CHANNEL = "optimistic-events";

    public enum Mode {
        /** Acks every message. */
        ACK,
        /** Nacks the first delivery of a payload, and acks the next ones. */
        NACK_FIRST,
        /** Keeps the messages without an outcome, until ack-held or nack-held. */
        HOLD
    }

    @Inject
    @Channel(CHANNEL)
    OutboxEmitter<String> emitter;

    @Inject
    Mutiny.SessionFactory sf;

    @Inject
    Mutiny.Session session;

    private volatile Mode mode = Mode.ACK;
    /** Every delivery, direct or by the relay. */
    private final List<String> delivered = new CopyOnWriteArrayList<>();
    /** The acked deliveries. */
    private final List<String> received = new CopyOnWriteArrayList<>();
    private final List<Message<?>> held = new CopyOnWriteArrayList<>();
    private final Set<String> nacked = ConcurrentHashMap.newKeySet();

    /** Called by {@link OptimisticTestConnector} for every message sent on the channel. */
    void consume(Message<?> message) {
        String payload = String.valueOf(message.getPayload());
        delivered.add(payload);
        switch (mode) {
            case HOLD -> held.add(message);
            case NACK_FIRST -> {
                if (nacked.add(payload)) {
                    message.nack(new RuntimeException("broker down"));
                } else {
                    received.add(payload);
                    message.ack();
                }
            }
            default -> {
                received.add(payload);
                message.ack();
            }
        }
    }

    /** Sets the consumer's mode, and forgets the previous deliveries and records. */
    @POST
    @Path("/reset")
    public Uni<Void> reset(@QueryParam("mode") Mode mode) {
        this.mode = mode;
        delivered.clear();
        received.clear();
        held.clear();
        nacked.clear();
        return sf.withTransaction(s -> s.createMutationQuery("delete from OutboxRecordEntity where channel = :channel")
                .setParameter("channel", CHANNEL)
                .executeUpdate())
                .replaceWithVoid();
    }

    @POST
    @Path("/mode")
    public void mode(@QueryParam("mode") Mode mode) {
        this.mode = mode;
    }

    @POST
    @Path("/send")
    public Uni<Void> send(@QueryParam("msg") String msg) {
        return sf.withTransaction(s -> emitter.send(msg));
    }

    @POST
    @Path("/send-with-entity-rollback")
    public Uni<Void> sendWithEntityRollback(@QueryParam("msg") String msg) {
        return sf.withTransaction(s -> s.persist(new ReactiveCustomer(msg))
                .chain(() -> emitter.send(msg))
                .chain(() -> Uni.createFrom().failure(new RuntimeException("forced rollback"))));
    }

    @POST
    @Path("/transactional/send")
    @Transactional
    public Uni<Void> transactionalSend(@QueryParam("msg") String msg) {
        return emitter.send(msg);
    }

    @POST
    @Path("/send-without-transaction")
    public Uni<Void> sendWithoutTransaction(@QueryParam("msg") String msg) {
        return emitter.send(msg);
    }

    @POST
    @Path("/ack-held")
    public void ackHeld() {
        for (Message<?> message : held) {
            received.add(String.valueOf(message.getPayload()));
            message.ack();
        }
        held.clear();
    }

    @POST
    @Path("/nack-held")
    public void nackHeld() {
        for (Message<?> message : held) {
            message.nack(new RuntimeException("late failure"));
        }
        held.clear();
    }

    @GET
    @Path("/delivered")
    public List<String> delivered() {
        return List.copyOf(delivered);
    }

    @GET
    @Path("/received")
    public List<String> received() {
        return List.copyOf(received);
    }

    @GET
    @Path("/held")
    public int heldCount() {
        return held.size();
    }

    /** The claim owner of each record on the channel, or an empty string for an unclaimed one. */
    @GET
    @Path("/rows")
    public Uni<List<String>> rows() {
        return sf.withSession(s -> s.createQuery(
                "select coalesce(e.claimedBy, '') from OutboxRecordEntity e where e.channel = :channel order by e.seq",
                String.class)
                .setParameter("channel", CHANNEL)
                .getResultList());
    }
}
