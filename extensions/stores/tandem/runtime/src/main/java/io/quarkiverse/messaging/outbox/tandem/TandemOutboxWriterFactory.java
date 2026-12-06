package io.quarkiverse.messaging.outbox.tandem;

import java.util.List;
import java.util.Locale;
import java.util.Optional;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.transaction.TransactionManager;

import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;

import com.codingful.tandem.jdbc.BucketCountGuard;
import com.codingful.tandem.jdbc.JdbcOutboxRepository;
import com.codingful.tandem.jdbc.Wakeup;

import io.agroal.api.AgroalDataSource;
import io.quarkiverse.messaging.outbox.spi.OutboxStoreContext;
import io.quarkiverse.messaging.outbox.spi.OutboxWriter;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.runtime.StartupEvent;
import io.smallrye.common.annotation.Identifier;

/**
 * The {@code tandem} store: a channel with {@code outbox.store=tandem} writes Tandem rows.
 * <p>
 * Application-wide settings use Tandem's own keys, shared with its relay:
 * <ul>
 * <li>{@code tandem.outbox.datasource}: the Agroal datasource holding {@code tandem_outbox}; the default one if
 * unset;</li>
 * <li>{@code tandem.outbox.bucket-count}: must match the relay's, 256 by default;</li>
 * <li>{@code tandem.outbox.wakeup}: {@code none} (default) or {@code pg-notify}.</li>
 * </ul>
 * Channel settings: {@code outbox.tandem.aggregate-type} (the channel name by default), {@code outbox.tandem.type},
 * and the generic {@code outbox.locked-write}, which is {@code true} by default on Tandem channels. Tandem's lock is
 * its own ({@code hashtext} of the key), so Tandem writers don't exclude writers of the other stores.
 */
@ApplicationScoped
@Identifier(TandemOutboxWriterFactory.NAME)
public class TandemOutboxWriterFactory implements OutboxWriter.Factory {

    public static final String NAME = "tandem";

    static final String DATASOURCE = "tandem.outbox.datasource";
    static final String BUCKET_COUNT = "tandem.outbox.bucket-count";
    static final String WAKEUP = "tandem.outbox.wakeup";
    static final int DEFAULT_BUCKET_COUNT = 256;

    static final String AGGREGATE_TYPE = "outbox.tandem.aggregate-type";
    static final String TYPE = "outbox.tandem.type";
    /** The generic setting, {@code OutboxConfig.LOCKED_WRITE} of the core, which this store doesn't depend on. */
    static final String LOCKED_WRITE = "outbox.locked-write";

    /** Tandem's {@code payload} column is {@code jsonb}. */
    static final String JSON = "application/json";

    @Inject
    @Any
    Instance<AgroalDataSource> dataSources;

    @Inject
    TransactionManager transactionManager;

    private volatile JdbcOutboxRepository repository;
    private final List<ConnectorMetadataMapping> connectorMappings = ConnectorMetadataMapping.available();

    /**
     * Checks the bucket count against the one stored in the database, as Tandem's own write side does before any
     * write: a different count would write rows into buckets the relay never polls. Runs at startup, outside any
     * transaction, and only when a channel writes to Tandem.
     */
    void checkBucketCount(@Observes StartupEvent event) {
        Config config = ConfigProvider.getConfig();
        if (!anyChannelUsesTandem(config)) {
            return;
        }
        BucketCountGuard.check(dataSource(config), bucketCount(config));
    }

    @Override
    public OutboxWriter create(OutboxStoreContext context) {
        String channel = context.getChannel();
        Config channelConfig = context.getChannelConfig();

        String contentType = context.getContentType().orElse(null);
        if (!JSON.equalsIgnoreCase(contentType)) {
            throw new IllegalStateException("Channel '" + channel + "' writes to Tandem, whose payload column is"
                    + " jsonb, but its payload mapper produces " + (contentType == null ? "an unknown content type"
                            : "'" + contentType + "'")
                    + ". Use a JSON mapper, such as the Jackson one");
        }
        String aggregateType = optional(channelConfig, AGGREGATE_TYPE).orElse(channel);
        if (aggregateType.isBlank()
                || aggregateType.codePointCount(0, aggregateType.length()) > TandemOutboxWriter.MAX_AGGREGATE_TYPE_LENGTH) {
            throw new IllegalStateException(AGGREGATE_TYPE + " of channel '" + channel + "' must have 1 to "
                    + TandemOutboxWriter.MAX_AGGREGATE_TYPE_LENGTH + " characters");
        }
        String type = optional(channelConfig, TYPE).orElse(null);
        // Tandem's own default: on for every channel, since its lock is per key whatever the channel's ordering.
        boolean lockedWrite = channelConfig == null ? true
                : channelConfig.getOptionalValue(LOCKED_WRITE, Boolean.class).orElse(true);

        return new TandemOutboxWriter(channel, repository(), transactionManager, connectorMappings, JSON,
                aggregateType, type, lockedWrite);
    }

    private JdbcOutboxRepository repository() {
        JdbcOutboxRepository current = repository;
        if (current == null) {
            synchronized (this) {
                current = repository;
                if (current == null) {
                    Config config = ConfigProvider.getConfig();
                    current = JdbcOutboxRepository.builder(dataSource(config), bucketCount(config))
                            .wakeup(wakeup(config))
                            .build();
                    repository = current;
                }
            }
        }
        return current;
    }

    private AgroalDataSource dataSource(Config config) {
        Optional<String> name = config.getOptionalValue(DATASOURCE, String.class);
        Instance<AgroalDataSource> selected = name.isEmpty() || DataSourceUtil.isDefault(name.get())
                ? dataSources.select(jakarta.enterprise.inject.Default.Literal.INSTANCE)
                : dataSources.select(new io.quarkus.agroal.DataSource.DataSourceLiteral(name.get()));
        if (!selected.isResolvable()) {
            throw new IllegalStateException("Tandem's datasource " + name.map(n -> "'" + n + "'").orElse("(default)")
                    + " is not configured. Configure it, or set " + DATASOURCE);
        }
        return selected.get();
    }

    private static int bucketCount(Config config) {
        return config.getOptionalValue(BUCKET_COUNT, Integer.class).orElse(DEFAULT_BUCKET_COUNT);
    }

    private static Wakeup wakeup(Config config) {
        String value = config.getOptionalValue(WAKEUP, String.class).orElse("none");
        return switch (value.toLowerCase(Locale.ROOT)) {
            case "none" -> Wakeup.NONE;
            case "pg-notify" -> Wakeup.PG_NOTIFY;
            default -> throw new IllegalStateException(WAKEUP + " must be 'none' or 'pg-notify', not '" + value + "'");
        };
    }

    private static Optional<String> optional(Config channelConfig, String key) {
        return channelConfig == null ? Optional.empty() : channelConfig.getOptionalValue(key, String.class);
    }

    private static boolean anyChannelUsesTandem(Config config) {
        for (String name : config.getPropertyNames()) {
            if (name.startsWith("mp.messaging.outgoing.") && name.endsWith(".outbox.store")
                    && NAME.equals(config.getOptionalValue(name, String.class).orElse(null))) {
                return true;
            }
        }
        return false;
    }
}
