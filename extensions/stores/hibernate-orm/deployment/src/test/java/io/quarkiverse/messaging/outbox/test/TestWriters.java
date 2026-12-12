package io.quarkiverse.messaging.outbox.test;

import static org.junit.jupiter.api.Assertions.fail;

import java.time.Clock;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.TransactionSynchronizationRegistry;

import org.eclipse.microprofile.config.Config;
import org.hibernate.SessionFactory;

import io.quarkiverse.messaging.outbox.hibernate.orm.HibernateOrmOutboxStore;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordSource;
import io.quarkiverse.messaging.outbox.spi.OutboxRecordSourceContext;
import io.quarkiverse.messaging.outbox.spi.OutboxStore;
import io.quarkiverse.messaging.outbox.spi.OutboxStoreContext;
import io.quarkiverse.messaging.outbox.spi.OutboxWrite;
import io.quarkiverse.messaging.outbox.spi.OutboxWriter;
import io.quarkiverse.messaging.outbox.spi.OutboxWriter.Feature;
import io.smallrye.common.annotation.Identifier;
import io.smallrye.mutiny.Uni;

/** Writers, stores and sources for the tests of the store SPI's startup checks. */
public final class TestWriters {

    private TestWriters() {
    }

    /** Asserts that startup failed with a root cause whose message contains every fragment. */
    static Consumer<Throwable> startupFailsWith(String... fragments) {
        return t -> {
            Throwable root = t;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            String message = String.valueOf(root.getMessage());
            for (String fragment : fragments) {
                if (!message.contains(fragment)) {
                    fail("Expected a startup failure mentioning '" + fragment + "', got: " + root);
                }
            }
        };
    }

    /**
     * A write-only writer: it records each write and relays nothing. Its features are the channel's
     * {@code outbox.test.features}.
     */
    @ApplicationScoped
    @Identifier("recording")
    public static class RecordingWriterFactory implements OutboxWriter.Factory {

        private final List<OutboxWrite> writes = new CopyOnWriteArrayList<>();
        private final Map<String, OutboxStoreContext> contexts = new ConcurrentHashMap<>();

        @Override
        public OutboxWriter create(OutboxStoreContext context) {
            contexts.put(context.getChannel(), context);
            Set<Feature> features = features(context.getChannelConfig());
            return new OutboxWriter() {
                @Override
                public Uni<Void> write(OutboxWrite write) {
                    writes.add(write);
                    return Uni.createFrom().voidItem();
                }

                @Override
                public Set<Feature> features() {
                    return features;
                }
            };
        }

        public List<OutboxWrite> writes() {
            return List.copyOf(writes);
        }

        public void clear() {
            writes.clear();
        }

        public OutboxStoreContext context(String channel) {
            return contexts.get(channel);
        }

        private static Set<Feature> features(Config config) {
            Set<Feature> features = EnumSet.noneOf(Feature.class);
            if (config != null) {
                config.getOptionalValues("outbox.test.features", String.class)
                        .ifPresent(names -> names.forEach(n -> features.add(Feature.valueOf(n))));
            }
            return features;
        }
    }

    /**
     * The Hibernate ORM store with one difference, chosen by the channel's {@code outbox.test.variant}:
     * {@code no-commit-hook} leaves the transaction manager out, so it can't hook into a commit;
     * {@code assigns-id} declares {@link Feature#ASSIGNS_ID}.
     */
    @ApplicationScoped
    @Identifier("orm-variant")
    public static class OrmVariantFactory implements OutboxStore.Factory {

        @Inject
        SessionFactory sessionFactory;

        @Inject
        TransactionSynchronizationRegistry txRegistry;

        @Override
        public OutboxStore create(OutboxStoreContext context) {
            String variant = context.getChannelConfig().getValue("outbox.test.variant", String.class);
            return switch (variant) {
                case "no-commit-hook" -> new HibernateOrmOutboxStore(sessionFactory, txRegistry, null, context,
                        Clock.systemUTC(), false, false);
                case "assigns-id" -> new HibernateOrmOutboxStore(sessionFactory, txRegistry, context,
                        Clock.systemUTC(), true) {
                    @Override
                    public Set<Feature> features() {
                        return EnumSet.of(Feature.ASSIGNS_ID);
                    }
                };
                default -> throw new IllegalArgumentException("Unknown variant " + variant);
            };
        }
    }

    /** A record source that does not honour claims, like one reading the transaction log. Never started. */
    @ApplicationScoped
    @Identifier("claim-blind")
    public static class ClaimBlindSourceFactory implements OutboxRecordSource.Factory {

        @Override
        public OutboxRecordSource create(OutboxRecordSourceContext context) {
            throw new UnsupportedOperationException("the startup check runs first");
        }
    }
}
