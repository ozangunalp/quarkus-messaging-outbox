package io.quarkiverse.messaging.outbox.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.jboss.logging.Logger;

import io.quarkiverse.messaging.outbox.spi.OutboxDelivery;
import io.quarkiverse.messaging.outbox.spi.OutboxDeliveryContext;
import io.quarkiverse.messaging.outbox.spi.OutboxRecord;
import io.smallrye.common.annotation.Identifier;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.smallrye.reactive.messaging.kafka.api.OutgoingKafkaRecordMetadata;

/**
 * Sends outbox records to Kafka inside a transaction. Each batch is committed atomically with a progress
 * record that lists the delivered seqs, so a restart after a crash skips what was already committed.
 * <p>
 * The progress is a record on a compacted topic (key = transactional id, value = seqs encoded by
 * {@link ProgressCodec}), sent in the same transaction as the batch. On {@link #open()}, the latest record
 * for the key is read to build the skip set. The topic is the channel's own by default, but may be shared, so the
 * read waits for the transactions open on it below its end, and searches backwards from there.
 * <p>
 * Records are serialized with the channel's {@code key.serializer} and {@code value.serializer}, and the producer
 * gets the channel's producer properties, as the SmallRye Kafka sink would.
 * <p>
 * A record is acked as soon as the producer has it, so the records of a batch are sent without waiting for each
 * other, also with strict ordering: the idempotent producer keeps their order within a partition, and a failed
 * send means the batch is not committed. The failure is reported by {@link #commit} as a
 * {@link OutboxDelivery.SendFailedException}.
 * <p>
 * Every operation that creates, commits, aborts or closes the producer runs on one {@link SequentialExecutor}, in
 * the order the relay asked for it. Sends run on the relay's context, and the dispatcher sends nothing while one
 * of those operations is in progress.
 * <p>
 * <b>Experimental.</b> This delivery may change in a future release.
 */
public class KafkaTransactionalDelivery implements OutboxDelivery {

    private static final Logger log = Logger.getLogger(KafkaTransactionalDelivery.class);

    static final int DEFAULT_MAX_PROGRESS_BYTES = 4000;
    private static final int PROGRESS_PARTITION = 0;
    /** Lets compaction run soon: it never cleans the segment being written, which rolls weekly by default. */
    private static final String PROGRESS_SEGMENT_MS = String.valueOf(TimeUnit.HOURS.toMillis(1));
    /**
     * How long the read of the progress may make no headway before open() gives up: a partial read would give a stale
     * skip set. The read waits there for a transaction open on a shared progress topic.
     */
    private static final Duration READ_STALL_TIMEOUT = Duration.ofSeconds(30);
    /** The longest topic name Kafka accepts. */
    private static final int MAX_TOPIC_NAME_LENGTH = 249;
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);
    /** The first window of the backward search, in offsets; each next window is four times larger. */
    private static final long FIRST_WINDOW = 64;

    private final OutboxDeliveryContext context;
    private final String transactionalId;
    private final String progressTopic;
    private final int maxProgressBytes;
    private final String defaultTopic;
    private final Properties producerProps;
    private final Properties consumerProps;
    private final Properties adminProps;
    private final Serializer<Object> keySerializer;
    private final Serializer<Object> valueSerializer;
    private final Executor relay;
    /** Why the open batch cannot commit, until commit() reports it. */
    private final AtomicReference<BatchFailure> batchFailure = new AtomicReference<>();
    /** Runs the producer's lifecycle operations one at a time. */
    private final Executor lifecycle = new SequentialExecutor(Infrastructure.getDefaultWorkerPool());

    private volatile KafkaProducer<byte[], byte[]> producer;
    private volatile boolean transactionOpen;
    /** An upper bound of the encoded progress of the open batch, in bytes. */
    private volatile int currentProgressSize;

    KafkaTransactionalDelivery(OutboxDeliveryContext context, Config appConfig) {
        this.context = context;
        Config cfg = context.getChannelConfig();
        String channel = context.getChannel();
        this.relay = context.getExecutor();

        this.transactionalId = opt(cfg, "outbox.kafka.transactional-id")
                .orElseGet(() -> opt(appConfig, "quarkus.application.name").map(app -> app + "-outbox-" + channel)
                        .orElse("outbox-" + channel));
        this.defaultTopic = opt(cfg, "topic").orElse(channel);
        // One topic per channel by default, written only by the channel's own producer: no other transaction can
        // hold the read back, and ACLs keep anyone else from writing a progress that would delete records never sent.
        this.progressTopic = opt(cfg, "outbox.kafka.progress.topic").orElse(transactionalId + "-progress");
        requireValidTopicName(progressTopic, channel);
        this.maxProgressBytes = opt(cfg, "outbox.kafka.progress.max-bytes")
                .map(Integer::parseInt).orElse(DEFAULT_MAX_PROGRESS_BYTES);

        Map<String, Object> clientConfig = clientConfig(cfg, appConfig);
        this.producerProps = buildProducerProperties(clientConfig);
        this.consumerProps = buildConsumerProperties(clientConfig);
        this.adminProps = buildAdminProperties(clientConfig);
        this.keySerializer = serializer(clientConfig, ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, true);
        this.valueSerializer = serializer(clientConfig, ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, false);
    }

    /**
     * The Kafka client configuration of the channel: the global {@code kafka.*} properties, overridden by the
     * channel's own attributes, which SmallRye passes to the Kafka client unprefixed. The outbox settings and the
     * connector's own attributes are passed too: Kafka ignores the names it does not know, and a serializer may
     * need some of them, such as a schema registry URL.
     */
    private static Map<String, Object> clientConfig(Config channelCfg, Config appConfig) {
        Map<String, Object> config = new HashMap<>();
        if (appConfig != null) {
            for (String key : appConfig.getPropertyNames()) {
                if (key.startsWith("kafka.")) {
                    appConfig.getOptionalValue(key, String.class)
                            .ifPresent(value -> config.put(key.substring("kafka.".length()), value));
                }
            }
        }
        if (channelCfg != null) {
            for (String key : channelCfg.getPropertyNames()) {
                String name = key.startsWith("kafka.") ? key.substring("kafka.".length()) : key;
                channelCfg.getOptionalValue(key, String.class).ifPresent(value -> config.put(name, value));
            }
        }
        return config;
    }

    /**
     * The producer's properties: the producer settings of the client configuration, then the ones this delivery
     * needs. Only names Kafka knows are kept, so that the producer does not warn about the others.
     */
    private Properties buildProducerProperties(Map<String, Object> clientConfig) {
        Properties props = new Properties();
        Set<String> known = ProducerConfig.configNames();
        clientConfig.forEach((name, value) -> {
            if (known.contains(name)) {
                props.put(name, value);
            }
        });
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return props;
    }

    /**
     * The progress topic is created on the first open(): an illegal name would fail there, on every retry, with an
     * unclear error. The default name comes from the transactional id, which may hold characters a topic may not.
     */
    private static void requireValidTopicName(String topic, String channel) {
        if (topic.isEmpty() || topic.length() > MAX_TOPIC_NAME_LENGTH || topic.equals(".") || topic.equals("..")
                || !topic.chars().allMatch(c -> (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                        || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-')) {
            throw new IllegalArgumentException("The outbox progress topic '" + topic + "' of channel '" + channel
                    + "' is not a legal Kafka topic name: use at most " + MAX_TOPIC_NAME_LENGTH + " letters, digits,"
                    + " '.', '_' or '-'. Set mp.messaging.outgoing." + channel + ".outbox.kafka.progress.topic, or"
                    + " outbox.kafka.transactional-id, from which the default name is made.");
        }
    }

    /**
     * The properties of the consumer that reads the progress: the consumer settings of the client configuration,
     * without a group, then the ones the read needs. A {@code client.id} gets a suffix, so it does not clash with
     * the producer's.
     */
    private static Properties buildConsumerProperties(Map<String, Object> clientConfig) {
        Properties props = known(clientConfig, ConsumerConfig.configNames());
        props.remove(ConsumerConfig.GROUP_ID_CONFIG);
        props.remove(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG);
        suffixClientId(props, "-progress");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // A seek below the log start must fail the read, not jump to the end and find nothing.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return props;
    }

    /** The properties of the admin client that checks the progress topic. */
    private static Properties buildAdminProperties(Map<String, Object> clientConfig) {
        Properties props = known(clientConfig, AdminClientConfig.configNames());
        suffixClientId(props, "-progress-admin");
        return props;
    }

    private static Properties known(Map<String, Object> clientConfig, Set<String> names) {
        Properties props = new Properties();
        clientConfig.forEach((name, value) -> {
            if (names.contains(name)) {
                props.put(name, value);
            }
        });
        return props;
    }

    private static void suffixClientId(Properties props, String suffix) {
        Object clientId = props.get(ConsumerConfig.CLIENT_ID_CONFIG);
        if (clientId != null) {
            props.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId + suffix);
        }
    }

    /**
     * Instantiates and configures the channel's serializer. The key serializer defaults to {@link StringSerializer},
     * as with the SmallRye Kafka sink; the value serializer must be set, which Quarkus does for most payload types.
     */
    @SuppressWarnings("unchecked")
    private Serializer<Object> serializer(Map<String, Object> clientConfig, String property, boolean isKey) {
        Object className = clientConfig.get(property);
        if (className == null && isKey) {
            className = StringSerializer.class.getName();
        }
        if (className == null) {
            throw new IllegalStateException("The Kafka transactional outbox delivery of channel '" + context.getChannel()
                    + "' needs a " + property + ": set mp.messaging.outgoing." + context.getChannel() + "." + property);
        }
        try {
            ClassLoader loader = Thread.currentThread().getContextClassLoader();
            if (loader == null) {
                loader = KafkaTransactionalDelivery.class.getClassLoader();
            }
            Serializer<Object> serializer = (Serializer<Object>) Class.forName(className.toString(), true, loader)
                    .getDeclaredConstructor().newInstance();
            serializer.configure(clientConfig, isKey);
            return serializer;
        } catch (ReflectiveOperationException | ClassCastException e) {
            throw new IllegalStateException("Cannot create the " + property + " " + className + " of channel '"
                    + context.getChannel() + "'", e);
        }
    }

    private static Optional<String> opt(Config cfg, String key) {
        return cfg == null ? Optional.empty() : cfg.getOptionalValue(key, String.class);
    }

    @Override
    public boolean batched() {
        return true;
    }

    /**
     * Creates a new producer and reads the progress. A producer left from before (after a failed commit) is closed
     * first. {@code initTransactions()} then fences any other producer with the same transactional id and aborts
     * a transaction that was not committed, so the progress read after it is final.
     * <p>
     * Fails if the progress cannot be read: an empty set would send the last committed batch again.
     */
    @Override
    public Uni<Set<Long>> open() {
        return Uni.createFrom().<Set<Long>> item(() -> {
            closeProducer();
            KafkaProducer<byte[], byte[]> created = newProducer();
            try {
                long end;
                try (Admin admin = Admin.create(adminProps)) {
                    ensureProgressTopic(admin);
                    end = progressEnd(admin);
                }
                Set<Long> progress = readProgress(end);
                producer = created;
                return progress;
            } catch (RuntimeException e) {
                closeQuietly(created);
                throw e;
            }
        }).runSubscriptionOn(lifecycle);
    }

    private TopicPartition progressPartition() {
        return new TopicPartition(progressTopic, PROGRESS_PARTITION);
    }

    /**
     * The progress is sent to the progress topic, which must exist and be compacted: a topic that deletes old
     * records would lose the progress of a channel that commits nothing for longer than its retention time. A missing
     * topic is created, compacted, with one partition and a short segment time so that compaction can run.
     */
    private void ensureProgressTopic(Admin admin) {
        boolean existed;
        try {
            existed = progressTopicExists(admin);
            if (!existed) {
                log.infof("Creating the outbox progress topic '%s' of channel '%s'", progressTopic,
                        context.getChannel());
                try {
                    admin.createTopics(List.of(new NewTopic(progressTopic, Optional.of(1), Optional.empty())
                            .configs(Map.of("cleanup.policy", "compact", "segment.ms", PROGRESS_SEGMENT_MS))))
                            .all().get(30, TimeUnit.SECONDS);
                } catch (ExecutionException e) {
                    // Created meanwhile, by another instance or channel, or by someone else: check it.
                    if (!(e.getCause() instanceof TopicExistsException)) {
                        throw e;
                    }
                    existed = true;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while checking the outbox progress topic of channel '"
                    + context.getChannel() + "'", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("The outbox progress topic '" + progressTopic + "' of channel '"
                    + context.getChannel() + "' does not exist and could not be created. Create it compacted, or set"
                    + " mp.messaging.outgoing." + context.getChannel() + ".outbox.kafka.progress.topic to a compacted"
                    + " topic that exists.", e);
        }
        if (existed) {
            requireCompacted(admin);
        }
    }

    private boolean progressTopicExists(Admin admin)
            throws InterruptedException, ExecutionException, TimeoutException {
        try {
            admin.describeTopics(List.of(progressTopic)).allTopicNames().get(30, TimeUnit.SECONDS);
            return true;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                return false;
            }
            throw e;
        }
    }

    private void requireCompacted(Admin admin) {
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, progressTopic);
        String policy;
        try {
            org.apache.kafka.clients.admin.Config config = admin.describeConfigs(List.of(resource)).all()
                    .get(30, TimeUnit.SECONDS).get(resource);
            ConfigEntry entry = config == null ? null : config.get("cleanup.policy");
            policy = entry == null ? null : entry.value();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while checking the outbox progress topic of channel '"
                    + context.getChannel() + "'", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Could not read the configuration of the outbox progress topic '"
                    + progressTopic + "' of channel '" + context.getChannel() + "'", e);
        }
        // compact,delete deletes by time too: an idle channel's progress would go after the retention time.
        Set<String> policies = policy == null ? Set.of()
                : Arrays.stream(policy.split(",")).map(String::trim).collect(Collectors.toSet());
        if (!policies.equals(Set.of("compact"))) {
            throw new IllegalStateException("The outbox progress topic '" + progressTopic + "' of channel '"
                    + context.getChannel() + "' has cleanup.policy=" + policy + ": it must be compact only, or the"
                    + " progress is deleted after the topic's retention time. Set cleanup.policy=compact on it, or"
                    + " set mp.messaging.outgoing." + context.getChannel() + ".outbox.kafka.progress.topic to"
                    + " another topic.");
        }
    }

    /**
     * Where the read of the progress ends: the high watermark of the progress partition, sampled once, after the
     * fencing. The progress committed last is below it.
     * <p>
     * A read_committed consumer reads up to the last stable offset, which a transaction open on the partition holds
     * back. On the channel's own topic there is none: initTransactions() has just aborted the channel's. On a shared
     * topic, one opened by another channel before the sample holds the read back until it ends, and the read waits
     * for it (see {@link #lastInWindow}) rather than stop early and miss a progress committed after it began. One
     * opened after the sample starts at or above the end, and cannot hold the read back.
     */
    private long progressEnd(Admin admin) {
        try {
            return latestOffset(admin, progressPartition(), IsolationLevel.READ_UNCOMMITTED);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while reading the outbox progress of channel '"
                    + context.getChannel() + "'", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Could not read the offsets of the outbox progress topic '"
                    + progressTopic + "' of channel '" + context.getChannel() + "'", e);
        }
    }

    private static long latestOffset(Admin admin, TopicPartition tp, IsolationLevel isolation)
            throws InterruptedException, ExecutionException, TimeoutException {
        return admin.listOffsets(Map.of(tp, OffsetSpec.latest()), new ListOffsetsOptions(isolation))
                .partitionResult(tp).get(30, TimeUnit.SECONDS).offset();
    }

    /**
     * The seqs of the channel's last committed batch: the value of the last record with the channel's key below
     * {@code end}. Searched backwards from {@code end}, in windows four times larger each time, since the record is
     * usually among the last ones. Compaction keeps the topic small, but never cleans the segment being written.
     * <p>
     * Fails rather than return a partial read, which would give a stale skip set: when the read makes no headway
     * for {@link #READ_STALL_TIMEOUT}, or when its position falls below the start of the log.
     */
    private Set<Long> readProgress(long end) {
        TopicPartition tp = progressPartition();
        byte[] key = transactionalId.getBytes(StandardCharsets.UTF_8);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.assign(List.of(tp));
            long start = consumer.beginningOffsets(List.of(tp)).getOrDefault(tp, 0L);
            long windowEnd = end;
            long window = FIRST_WINDOW;
            while (windowEnd > start) {
                long windowStart = Math.max(start, windowEnd - window);
                Progress found = lastInWindow(consumer, tp, key, windowStart, windowEnd);
                if (found != null) {
                    return found.value() == null || found.value().length == 0 ? Set.of()
                            : ProgressCodec.decode(found.value());
                }
                windowEnd = windowStart;
                window = Math.min(window, 1L << 40) * 4;
            }
            return Set.of();
        } catch (IllegalStateException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new IllegalStateException("Could not read the outbox progress of channel '" + context.getChannel()
                    + "' from topic '" + progressTopic + "'", e);
        }
    }

    /**
     * The last record with the key in [{@code from}, {@code to}), or {@code null} if there is none. Reads until the
     * position reaches {@code to}: the read_committed consumer moves past aborted records and transaction markers,
     * and stops at a transaction still open, until it ends. A read that makes no headway for
     * {@link #READ_STALL_TIMEOUT} fails.
     */
    private Progress lastInWindow(KafkaConsumer<byte[], byte[]> consumer, TopicPartition tp, byte[] key, long from,
            long to) {
        consumer.seek(tp, from);
        Progress last = null;
        long position = consumer.position(tp);
        long stalledSince = System.nanoTime();
        while (position < to) {
            for (ConsumerRecord<byte[], byte[]> record : consumer.poll(POLL_TIMEOUT).records(tp)) {
                if (record.offset() < to && Arrays.equals(record.key(), key)) {
                    last = new Progress(record.value());
                }
            }
            long now = consumer.position(tp);
            if (now > position) {
                position = now;
                stalledSince = System.nanoTime();
            } else if (System.nanoTime() - stalledSince >= READ_STALL_TIMEOUT.toNanos()) {
                throw new IllegalStateException("The read of the outbox progress of channel '" + context.getChannel()
                        + "' from topic '" + progressTopic + "' made no headway for " + READ_STALL_TIMEOUT.toSeconds()
                        + " s at offset " + position + " of " + to + ", probably held back by a transaction open on"
                        + " the topic. The relay tries again later.");
            }
        }
        return last;
    }

    /** A progress record's value; {@code null} for a tombstone. */
    private record Progress(byte[] value) {
    }

    @Override
    public void send(OutboxRecord record, Message<?> message) {
        KafkaProducer<byte[], byte[]> producer = this.producer;
        if (producer == null) {
            message.nack(new IllegalStateException("The outbox delivery of channel '" + context.getChannel()
                    + "' is not open"));
            return;
        }
        ProducerRecord<byte[], byte[]> producerRecord;
        try {
            producerRecord = buildProducerRecord(record, message);
        } catch (Exception e) {
            message.nack(e); // the record itself cannot be serialized
            return;
        }
        try {
            if (batchFailure.get() == null) {
                if (!transactionOpen) {
                    producer.beginTransaction();
                    transactionOpen = true;
                }
                producer.send(producerRecord, (metadata, exception) -> {
                    if (exception instanceof ProducerFencedException
                            || exception instanceof InvalidProducerEpochException) {
                        log.warnf(exception, "Outbox producer of channel '%s' was fenced", context.getChannel());
                        relay.execute(context.getLostAccess());
                    } else if (exception != null) {
                        // A failed send is reported rather than a refusal: the dispatcher can retry or park it.
                        batchFailure.updateAndGet(f -> f == null || f.record() == null
                                ? new BatchFailure(record, exception)
                                : f);
                    }
                });
            }
            // Otherwise the batch is already lost: the record is not sent, and goes again after the abort.
        } catch (ProducerFencedException | InvalidProducerEpochException e) {
            log.warnf(e, "Outbox producer of channel '%s' was fenced", context.getChannel());
            context.getLostAccess().run();
            return;
        } catch (Exception e) {
            // The producer refused the send because of its own state, usually because an earlier send of the
            // batch failed: once a send fails, the producer refuses every other send of the transaction. That
            // is not this record's fault, so it is not nacked: commit() reports the send that failed.
            batchFailure.compareAndSet(null, new BatchFailure(null, e));
        }
        currentProgressSize += progressSizeOf(record);
        // The producer has the record, or the batch is lost: either way commit() tells.
        message.ack();
    }

    /**
     * Builds the record as the SmallRye Kafka sink would: topic, partition, timestamp, key and headers from the
     * restored {@link OutgoingKafkaRecordMetadata}, the channel's topic or name otherwise, and the key and payload
     * serialized with the channel's serializers.
     */
    @SuppressWarnings({ "unchecked", "rawtypes" })
    private ProducerRecord<byte[], byte[]> buildProducerRecord(OutboxRecord record, Message<?> message) {
        String topic = null;
        Integer partition = null;
        Long timestamp = null;
        Object key = record.getMsgKey();
        Iterable<Header> headers = List.of();

        var opt = message.getMetadata(OutgoingKafkaRecordMetadata.class);
        if (opt.isPresent()) {
            OutgoingKafkaRecordMetadata<?> meta = opt.get();
            if (meta.getTopic() != null) {
                topic = meta.getTopic();
            }
            if (meta.getPartition() >= 0) {
                partition = meta.getPartition();
            }
            if (meta.getTimestamp() != null) {
                timestamp = meta.getTimestamp().toEpochMilli();
            }
            if (meta.getKey() != null) {
                key = meta.getKey();
            }
            if (meta.getHeaders() != null) {
                headers = (Iterable) meta.getHeaders();
            }
        }

        if (topic == null) {
            topic = defaultTopic;
        }

        RecordHeaders recordHeaders = new RecordHeaders();
        for (Header h : headers) {
            recordHeaders.add(h);
        }
        // The Kafka metadata converter already adds it; a converter list without it does not.
        if (record.getId() != null && recordHeaders.lastHeader("outbox-id") == null) {
            recordHeaders.add(new RecordHeader("outbox-id",
                    record.getId().toString().getBytes(StandardCharsets.UTF_8)));
        }
        // Serializers may add headers of their own, such as a schema id.
        byte[] keyBytes = key == null ? null : keySerializer.serialize(topic, recordHeaders, key);
        byte[] value = valueSerializer.serialize(topic, recordHeaders, message.getPayload());
        return new ProducerRecord<>(topic, partition, timestamp, keyBytes, value, recordHeaders);
    }

    /**
     * Why the open batch cannot commit: a send that failed, or, with no {@code record}, a send the producer refused
     * because of its own state.
     */
    private record BatchFailure(OutboxRecord record, Exception error) {
    }

    /**
     * The progress of a batch is one record, so {@code outbox.kafka.progress.max-bytes} bounds the batch. It must stay
     * under the broker's {@code max.message.bytes} and the producer's {@code max.request.size}, 1 MB by default.
     */
    @Override
    public boolean hasRoomFor(OutboxRecord record) {
        if (currentProgressSize == 0) {
            return true; // a batch always takes at least one record
        }
        return currentProgressSize + progressSizeOf(record) <= maxProgressBytes;
    }

    /**
     * An upper bound of the bytes one more record adds to the progress: the version byte and the first seq for
     * the first record, then at most the varint of the seq itself, since a gap is never larger.
     */
    private int progressSizeOf(OutboxRecord record) {
        return currentProgressSize == 0 ? ProgressCodec.HEADER_BYTES : ProgressCodec.gapBytesAtMost(record.getSeq());
    }

    /**
     * Commits the batch together with its progress. Any failure other than fencing is passed on: the dispatcher
     * then opens the delivery again, which tells whether the commit went through.
     */
    @Override
    public Uni<Void> commit(List<OutboxRecord> batch) {
        return Uni.createFrom().<Void> item(() -> {
            KafkaProducer<byte[], byte[]> producer = requireProducer();
            try {
                // Every send of the batch has completed, and its callback has run, once flush() returns.
                producer.flush();
                BatchFailure failure = batchFailure.getAndSet(null);
                if (failure != null && failure.record() != null) {
                    throw new OutboxDelivery.SendFailedException(failure.record(), failure.error());
                }
                if (failure != null) {
                    // No send failed, yet the producer refused one: the dispatcher opens the delivery again.
                    throw new IllegalStateException("The producer of channel '" + context.getChannel()
                            + "' refused a send of the batch", failure.error());
                }
                byte[] progressKey = transactionalId.getBytes(StandardCharsets.UTF_8);
                byte[] progressValue = ProgressCodec.encode(batch.stream().map(OutboxRecord::getSeq).toList());
                producer.send(new ProducerRecord<>(progressTopic, PROGRESS_PARTITION, progressKey, progressValue));
                producer.commitTransaction();
                transactionOpen = false;
                currentProgressSize = 0;
                return null;
            } catch (ProducerFencedException | InvalidProducerEpochException e) {
                log.warnf(e, "Outbox producer of channel '%s' was fenced during commit", context.getChannel());
                relay.execute(context.getLostAccess());
                throw e;
            }
        }).runSubscriptionOn(lifecycle);
    }

    /**
     * Aborts the open transaction, then replaces the producer, so that the next batch starts from a clean one
     * whatever state the failed send left it in. Nothing was committed, so the progress does not need reading.
     */
    @Override
    public Uni<Void> abort() {
        return Uni.createFrom().<Void> item(() -> {
            KafkaProducer<byte[], byte[]> producer = this.producer;
            if (producer == null) {
                return null; // closed in the meantime: the next open() starts clean
            }
            try {
                if (transactionOpen) {
                    producer.abortTransaction();
                }
            } catch (ProducerFencedException | InvalidProducerEpochException e) {
                log.warnf(e, "Outbox producer of channel '%s' was fenced during abort", context.getChannel());
                relay.execute(context.getLostAccess());
                return null;
            } catch (Exception e) {
                log.warnf(e, "Abort failed on channel '%s'", context.getChannel());
            }
            closeProducer();
            this.producer = newProducer();
            return null;
        }).runSubscriptionOn(lifecycle);
    }

    @Override
    public Uni<Void> close() {
        return Uni.createFrom().<Void> item(() -> {
            closeProducer();
            return null;
        }).runSubscriptionOn(lifecycle);
    }

    private KafkaProducer<byte[], byte[]> requireProducer() {
        KafkaProducer<byte[], byte[]> producer = this.producer;
        if (producer == null) {
            throw new IllegalStateException("The outbox delivery of channel '" + context.getChannel() + "' is not open");
        }
        return producer;
    }

    /**
     * A new producer, its transactions initialized: that fences any other producer with the same transactional id
     * and aborts the transaction it left open. Only called on the lifecycle executor.
     */
    private KafkaProducer<byte[], byte[]> newProducer() {
        KafkaProducer<byte[], byte[]> created = new KafkaProducer<>(producerProps);
        try {
            created.initTransactions();
            return created;
        } catch (RuntimeException e) {
            closeQuietly(created);
            throw e;
        }
    }

    /** Closes the current producer, if any. Only called on the lifecycle executor. */
    private void closeProducer() {
        KafkaProducer<byte[], byte[]> current = producer;
        producer = null;
        transactionOpen = false;
        currentProgressSize = 0;
        batchFailure.set(null);
        if (current != null) {
            closeQuietly(current);
        }
    }

    private void closeQuietly(KafkaProducer<byte[], byte[]> producer) {
        try {
            producer.close(Duration.ofSeconds(5));
        } catch (Exception e) {
            log.warnf(e, "Producer close failed on channel '%s'", context.getChannel());
        }
    }

    /** Creates a {@link KafkaTransactionalDelivery}. */
    @ApplicationScoped
    @Identifier("kafka-transactional")
    public static class Factory implements OutboxDelivery.Factory {

        @Inject
        Config appConfig;

        @Override
        public OutboxDelivery create(OutboxDeliveryContext context) {
            return new KafkaTransactionalDelivery(context, appConfig);
        }
    }
}
