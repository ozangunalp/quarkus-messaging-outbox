package io.quarkiverse.messaging.outbox.tandem;

import java.util.List;
import java.util.Set;
import java.util.UUID;

import jakarta.transaction.Status;
import jakarta.transaction.SystemException;
import jakarta.transaction.TransactionManager;

import org.eclipse.microprofile.reactive.messaging.Metadata;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.port.OutboxRepository;

import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.quarkiverse.messaging.outbox.spi.OutboxWrite;
import io.quarkiverse.messaging.outbox.spi.OutboxWriter;
import io.smallrye.mutiny.Uni;

/**
 * Writes each record as a row of Tandem's {@code tandem_outbox}, in the caller's JTA transaction. Tandem's relay
 * publishes the rows; this extension's relay never reads them.
 */
public class TandemOutboxWriter implements OutboxWriter {

    /** The longest {@code aggregate_type} the column takes, in code points. */
    static final int MAX_AGGREGATE_TYPE_LENGTH = 255;

    private final String channel;
    private final OutboxRepository repository;
    private final TransactionManager transactionManager;
    private final List<ConnectorMetadataMapping> connectorMappings;
    private final String contentType;
    private final String aggregateType;
    private final String type;
    private final boolean lockedWrite;

    TandemOutboxWriter(String channel, OutboxRepository repository, TransactionManager transactionManager,
            List<ConnectorMetadataMapping> connectorMappings, String contentType, String aggregateType, String type,
            boolean lockedWrite) {
        this.channel = channel;
        this.repository = repository;
        this.transactionManager = transactionManager;
        this.connectorMappings = connectorMappings;
        this.contentType = contentType;
        this.aggregateType = aggregateType;
        this.type = type;
        this.lockedWrite = lockedWrite;
    }

    @Override
    public Set<Feature> features() {
        // Tandem's row id is an identity column: the emitter assigns no UUID. Nothing hooks into the commit, and
        // Tandem's relay deletes the rows it published. Locked writes map to Tandem's own lockedWrite.
        return Set.of(Feature.ASSIGNS_ID, Feature.LOCKED_WRITE);
    }

    @Override
    public Uni<Void> write(OutboxWrite write) {
        // Runs on the subscribing thread, the caller's, where the JTA transaction lives.
        return Uni.createFrom().item(() -> {
            requireActiveTransaction();
            repository.insert(toMessage(write.record(), write.metadata()));
            return null;
        });
    }

    OutboxMessage toMessage(OutboxRecord record, Metadata metadata) {
        String key = record.getMsgKey();
        TandemMetadata tandem = metadata.get(TandemMetadata.class).orElse(TandemMetadata.empty());

        RowHeaders headers = new RowHeaders(channel, key, contentType);
        for (ConnectorMetadataMapping mapping : connectorMappings) {
            mapping.apply(metadata, headers);
        }

        OutboxMessage.Builder message = OutboxMessage.builder()
                .aggregateType(tandem.getAggregateType().orElse(aggregateType))
                .payload(record.getPayload())
                .contentType(contentType)
                .headers(headers.asMap());
        tandem.getType().or(() -> java.util.Optional.ofNullable(type)).ifPresent(message::type);

        if (key == null) {
            // No key, so no order to keep: a random aggregate id spreads the rows over the buckets.
            if (tandem.getSeq().isPresent()) {
                throw headers.refused("TandemMetadata sets a seq, but the message has no key to number it within."
                        + " Set the key with OutboxMetadata.withKey");
            }
            if (tandem.getLockedWrite().orElse(false)) {
                throw headers.refused("TandemMetadata asks for a locked write, but the message has no key to lock."
                        + " Set the key with OutboxMetadata.withKey");
            }
            message.aggregateId(UUID.randomUUID().toString()).unsequenced();
        } else {
            try {
                message.aggregateId(key);
            } catch (IllegalArgumentException e) {
                throw headers.refused("the key is not a valid Tandem aggregate id: " + e.getMessage());
            }
            tandem.getSeq().ifPresentOrElse(message::seq, message::unsequenced);
            if (tandem.getLockedWrite().orElse(lockedWrite)) {
                message.lockedWrite();
            }
        }
        try {
            return message.build();
        } catch (IllegalArgumentException e) {
            throw headers.refused(e.getMessage());
        }
    }

    private void requireActiveTransaction() {
        int status;
        try {
            status = transactionManager.getStatus();
        } catch (SystemException e) {
            throw new IllegalStateException("Cannot read the transaction status for channel '" + channel + "'", e);
        }
        if (status != Status.STATUS_ACTIVE) {
            throw new IllegalStateException("No active transaction: channel '" + channel + "' writes to Tandem in"
                    + " the caller's JTA transaction. Send from a @Transactional method");
        }
    }
}
