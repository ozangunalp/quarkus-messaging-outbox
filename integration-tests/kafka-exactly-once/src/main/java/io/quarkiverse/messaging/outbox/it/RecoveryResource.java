package io.quarkiverse.messaging.outbox.it;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.persistence.EntityManager;
import jakarta.transaction.Transactional;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.QueryParam;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Incoming;

import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata;

/**
 * Channels for the recovery tests: {@code crash-test}, whose delivery crashes after its first commit,
 * {@code fence-test}, whose producer the test fences, and {@code oversize-test}, whose producer rejects records
 * over 1 KiB.
 */
@Path("/recovery")
@ApplicationScoped
public class RecoveryResource {

    /** The transactional id of the {@code fence-test} channel, set in application.properties. */
    static final String FENCE_TEST_TRANSACTIONAL_ID = "it-fence-test";

    @Inject
    @Channel("crash-test")
    OutboxEmitter<String> crashEmitter;

    @Inject
    @Channel("fence-test")
    OutboxEmitter<String> fenceEmitter;

    @Inject
    @Channel("oversize-test")
    OutboxEmitter<String> oversizeEmitter;

    @Inject
    @Channel("lso-test")
    OutboxEmitter<String> lsoEmitter;

    /** The producer holding a transaction open on the {@code lso-test} progress topic. */
    private volatile KafkaProducer<byte[], byte[]> holder;

    @Inject
    EntityManager em;

    @ConfigProperty(name = "kafka.bootstrap.servers")
    String bootstrapServers;

    /**
     * The progress topic of the {@code lso-test} channel, read from its configuration: the transaction must be held
     * on the very topic the channel reads, whatever its name resolves to.
     */
    @ConfigProperty(name = "mp.messaging.outgoing.lso-test.outbox.kafka.progress.topic")
    String lsoProgressTopic;

    private final Map<String, List<String>> received = new ConcurrentHashMap<>();
    private final Map<String, List<String>> outboxIds = new ConcurrentHashMap<>();

    @Incoming("crash-test-in")
    public void consumeCrash(String payload, IncomingKafkaRecordMetadata<?, ?> meta) {
        record("crash-test", payload, meta);
    }

    @Incoming("fence-test-in")
    public void consumeFence(String payload, IncomingKafkaRecordMetadata<?, ?> meta) {
        record("fence-test", payload, meta);
    }

    @Incoming("oversize-test-in")
    public void consumeOversize(String payload, IncomingKafkaRecordMetadata<?, ?> meta) {
        record("oversize-test", payload, meta);
    }

    @Incoming("lso-test-in")
    public void consumeLso(String payload, IncomingKafkaRecordMetadata<?, ?> meta) {
        record("lso-test", payload, meta);
    }

    private void record(String channel, String payload, IncomingKafkaRecordMetadata<?, ?> meta) {
        received.computeIfAbsent(channel, c -> new CopyOnWriteArrayList<>()).add(payload);
        if (meta.getHeaders() != null) {
            var header = meta.getHeaders().lastHeader("outbox-id");
            if (header != null) {
                outboxIds.computeIfAbsent(channel, c -> new CopyOnWriteArrayList<>())
                        .add(new String(header.value(), StandardCharsets.UTF_8));
            }
        }
    }

    @POST
    @Path("/{channel}/send")
    @Transactional
    public void send(@PathParam("channel") String channel, @QueryParam("msg") String msg) {
        switch (channel) {
            case "crash-test" -> crashEmitter.sendAndAwait(msg);
            case "fence-test" -> fenceEmitter.sendAndAwait(msg);
            case "oversize-test" -> oversizeEmitter.sendAndAwait(msg);
            case "lso-test" -> lsoEmitter.sendAndAwait(msg);
            default -> throw new IllegalArgumentException("Unknown channel " + channel);
        }
    }

    /** Sends {@code count} messages in one transaction, so that the relay sends them as one batch. */
    @POST
    @Path("/lso-test/send-all")
    @Transactional
    public void sendAllLso(@QueryParam("prefix") String prefix, @QueryParam("count") int count) {
        for (int i = 0; i < count; i++) {
            lsoEmitter.sendAndAwait(prefix + i);
        }
    }

    /**
     * Opens a transaction on the {@code lso-test} progress topic and leaves it open, as a relay that crashed
     * between sending its progress and committing would. The topic is created first, compacted, as the delivery
     * requires.
     */
    @POST
    @Path("/lso/hold")
    public void holdProgressTransaction() throws Exception {
        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        try (Admin admin = Admin.create(adminProps)) {
            admin.createTopics(List.of(new NewTopic(lsoProgressTopic, Optional.of(1), Optional.empty())
                    .configs(Map.of("cleanup.policy", "compact")))).all().get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw e;
            }
        }
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "it-lso-holder");
        // Longer than the test can take, so the transaction is still open when the test releases it.
        props.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, "300000");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props);
        producer.initTransactions();
        producer.beginTransaction();
        producer.send(new ProducerRecord<>(lsoProgressTopic, 0, "it-lso-holder".getBytes(StandardCharsets.UTF_8),
                new byte[] { 0 })).get(30, TimeUnit.SECONDS);
        holder = producer;
    }

    /**
     * Commits the transaction held open by {@link #holdProgressTransaction()}, if any, and closes its producer even
     * when the commit fails. Safe to call more than once.
     */
    @POST
    @Path("/lso/release")
    public void releaseProgressTransaction() {
        KafkaProducer<byte[], byte[]> producer = holder;
        holder = null;
        if (producer != null) {
            try {
                producer.commitTransaction();
            } finally {
                producer.close();
            }
        }
    }

    @GET
    @Path("/lso/crashes")
    public int lsoCrashes() {
        return CrashAfterCommitDelivery.lsoCrashes.get();
    }

    @GET
    @Path("/{channel}/received")
    public List<String> received(@PathParam("channel") String channel) {
        return List.copyOf(received.getOrDefault(channel, List.of()));
    }

    @GET
    @Path("/{channel}/received/outbox-ids")
    public List<String> outboxIds(@PathParam("channel") String channel) {
        return List.copyOf(outboxIds.getOrDefault(channel, List.of()));
    }

    /** The outbox rows of the channel that are still in the table. */
    @GET
    @Path("/{channel}/pending")
    public long pending(@PathParam("channel") String channel) {
        Number count = (Number) em.createNativeQuery("select count(*) from outbox_record where channel = :channel")
                .setParameter("channel", channel)
                .getSingleResult();
        return count.longValue();
    }

    /** The attempts of the channel's rows still in the table. */
    @GET
    @Path("/{channel}/attempts")
    @SuppressWarnings("unchecked")
    public List<Integer> attempts(@PathParam("channel") String channel) {
        List<Number> attempts = em.createNativeQuery("select attempts from outbox_record where channel = :channel")
                .setParameter("channel", channel)
                .getResultList();
        return attempts.stream().map(Number::intValue).toList();
    }

    @GET
    @Path("/crashes")
    public int crashes() {
        return CrashAfterCommitDelivery.crashes.get();
    }

    /**
     * Starts a producer with the {@code fence-test} channel's transactional id, as a relay taking the channel over
     * would. Its {@code initTransactions()} fences the relay's producer.
     */
    @POST
    @Path("/fence")
    public void fence() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, FENCE_TEST_TRANSACTIONAL_ID);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<byte[], byte[]> intruder = new KafkaProducer<>(props)) {
            intruder.initTransactions();
        }
    }
}
