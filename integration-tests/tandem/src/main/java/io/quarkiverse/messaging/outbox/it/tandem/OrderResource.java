package io.quarkiverse.messaging.outbox.it.tandem;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import javax.sql.DataSource;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.QueryParam;

import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;

import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkiverse.messaging.outbox.OutboxMetadata;
import io.quarkiverse.messaging.outbox.tandem.TandemMetadata;

@Path("/orders")
@ApplicationScoped
public class OrderResource {

    @Inject
    @Channel("order-events")
    OutboxEmitter<OrderEvent> emitter;

    @Inject
    DataSource dataSource;

    @POST
    @Path("/place")
    @Transactional
    public void placeOrder(@QueryParam("id") String id, @QueryParam("amount") int amount) {
        emitter.sendAndAwait(id, new OrderEvent(id, amount));
    }

    @POST
    @Path("/place-sequenced")
    @Transactional
    public void placeOrderSequenced(@QueryParam("id") String id, @QueryParam("amount") int amount,
            @QueryParam("seq") long seq) {
        emitter.sendMessageAndAwait(Message.of(new OrderEvent(id, amount),
                Metadata.of(OutboxMetadata.withKey(id), TandemMetadata.withSeq(seq))));
    }

    @GET
    @Path("/rows")
    public List<Map<String, Object>> rows() throws SQLException {
        List<Map<String, Object>> rows = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "select aggregate_id, aggregate_type, type, bucket, seq, payload, status"
                                + " from tandem_outbox order by id");
                ResultSet rs = statement.executeQuery()) {
            while (rs.next()) {
                long seqValue = rs.getLong("seq");
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("aggregateId", rs.getString("aggregate_id"));
                row.put("aggregateType", rs.getString("aggregate_type"));
                row.put("type", rs.getString("type"));
                row.put("bucket", rs.getInt("bucket"));
                row.put("seq", rs.wasNull() ? null : seqValue);
                row.put("payload", rs.getString("payload"));
                row.put("status", rs.getInt("status"));
                rows.add(row);
            }
        }
        return rows;
    }

    @GET
    @Path("/count")
    public long count() throws SQLException {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement("select count(*) from tandem_outbox");
                ResultSet rs = statement.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
