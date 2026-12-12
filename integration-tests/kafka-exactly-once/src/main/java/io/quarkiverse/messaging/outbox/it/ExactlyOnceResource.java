package io.quarkiverse.messaging.outbox.it;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.QueryParam;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Incoming;

import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata;

@Path("/exactly-once")
@ApplicationScoped
public class ExactlyOnceResource {

    @Inject
    @Channel("exactly-once")
    OutboxEmitter<String> emitter;

    private final List<String> received = new CopyOnWriteArrayList<>();
    private final List<String> outboxIds = new CopyOnWriteArrayList<>();

    @Incoming("exactly-once-in")
    public void consume(String payload, IncomingKafkaRecordMetadata<?, ?> meta) {
        received.add(payload);
        if (meta.getHeaders() != null) {
            var header = meta.getHeaders().lastHeader("outbox-id");
            if (header != null) {
                outboxIds.add(new String(header.value(), StandardCharsets.UTF_8));
            }
        }
    }

    @POST
    @Path("/send")
    @Transactional
    public void send(@QueryParam("msg") String msg) {
        emitter.sendAndAwait(msg);
    }

    @GET
    @Path("/received/count")
    public long receivedCount() {
        return received.size();
    }

    @GET
    @Path("/received")
    public List<String> received() {
        return List.copyOf(received);
    }

    @GET
    @Path("/received/outbox-ids")
    public List<String> outboxIds() {
        return List.copyOf(outboxIds);
    }

    @POST
    @Path("/received/clear")
    public void clear() {
        received.clear();
        outboxIds.clear();
    }
}
