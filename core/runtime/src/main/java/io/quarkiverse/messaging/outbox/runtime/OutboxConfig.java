package io.quarkiverse.messaging.outbox.runtime;

import java.time.Duration;
import java.util.Optional;

import org.eclipse.microprofile.config.Config;
import org.jboss.logging.Logger;

public class OutboxConfig {

    private static final Logger log = Logger.getLogger(OutboxConfig.class);

    public static final String MODE_TRANSACTIONAL = "transactional";
    public static final String MODE_OPTIMISTIC = "optimistic";
    /** Deprecated alias of {@link #MODE_OPTIMISTIC}. */
    private static final String MODE_FALLBACK = "fallback";

    public static final String ORDERING_STRICT = "strict";
    public static final String ORDERING_KEY = "key";
    public static final String ORDERING_NONE = "none";

    public static final String LOCKED_WRITE = "outbox.locked-write";
    /** The default {@code outbox.relay.source}, which claims records from the outbox table. */
    public static final String SOURCE_POLLING = "polling";
    public static final String LOCKED_WRITE_LOCK = "outbox.locked-write.lock";
    /** The database's native lock if there is one, the lock table otherwise. */
    public static final String LOCK_AUTO = "auto";
    /** The database's native lock; refused on a database without one. */
    public static final String LOCK_NATIVE = "native";
    /** The lock table, on any database. */
    public static final String LOCK_TABLE = "table";

    static final Duration DEFAULT_ACK_WAIT = Duration.ofMillis(50);
    /** Just above the Kafka producer's default delivery timeout (2 minutes), after which it nacks. */
    static final Duration DEFAULT_MAX_HOLD = Duration.ofMinutes(3);

    private final String store;
    private final String keyExtractor;
    private final int batchSize;
    private final int maxAttempts;
    private final Duration backoffInitial;
    private final Duration backoffMax;
    private final Duration pollInterval;
    private final Duration leaseDuration;
    private final String ordering;
    private final String retention;
    private final int maxInFlight;
    private final boolean relayEnabled;
    private final Duration retentionPeriod;
    private final Duration purgeInterval;
    private final String mode;
    private final Duration ackWait;
    private final Duration maxHold;
    private final String rollbackHandler;

    public OutboxConfig(int batchSize, int maxAttempts, Duration backoffInitial, Duration backoffMax,
            Duration pollInterval, Duration leaseDuration, String ordering, String retention, int maxInFlight) {
        this(null, batchSize, maxAttempts, backoffInitial, backoffMax, pollInterval, leaseDuration, ordering, retention,
                maxInFlight, true);
    }

    public OutboxConfig(int batchSize, int maxAttempts, Duration backoffInitial, Duration backoffMax,
            Duration pollInterval, Duration leaseDuration, String ordering, String retention, int maxInFlight,
            boolean relayEnabled) {
        this(null, batchSize, maxAttempts, backoffInitial, backoffMax, pollInterval, leaseDuration, ordering, retention,
                maxInFlight, relayEnabled);
    }

    public OutboxConfig(String store, int batchSize, int maxAttempts, Duration backoffInitial, Duration backoffMax,
            Duration pollInterval, Duration leaseDuration, String ordering, String retention, int maxInFlight,
            boolean relayEnabled) {
        this(store, null, batchSize, maxAttempts, backoffInitial, backoffMax, pollInterval, leaseDuration, ordering,
                retention, maxInFlight, relayEnabled);
    }

    public OutboxConfig(String store, String keyExtractor, int batchSize, int maxAttempts, Duration backoffInitial,
            Duration backoffMax, Duration pollInterval, Duration leaseDuration, String ordering, String retention,
            int maxInFlight, boolean relayEnabled) {
        this(store, keyExtractor, batchSize, maxAttempts, backoffInitial, backoffMax, pollInterval, leaseDuration,
                ordering, retention, maxInFlight, relayEnabled, Duration.ofDays(7), Duration.ofHours(1));
    }

    public OutboxConfig(String store, String keyExtractor, int batchSize, int maxAttempts, Duration backoffInitial,
            Duration backoffMax, Duration pollInterval, Duration leaseDuration, String ordering, String retention,
            int maxInFlight, boolean relayEnabled, Duration retentionPeriod, Duration purgeInterval) {
        this(store, keyExtractor, batchSize, maxAttempts, backoffInitial, backoffMax, pollInterval, leaseDuration,
                ordering, retention, maxInFlight, relayEnabled, retentionPeriod, purgeInterval,
                "transactional", DEFAULT_ACK_WAIT);
    }

    public OutboxConfig(String store, String keyExtractor, int batchSize, int maxAttempts, Duration backoffInitial,
            Duration backoffMax, Duration pollInterval, Duration leaseDuration, String ordering, String retention,
            int maxInFlight, boolean relayEnabled, Duration retentionPeriod, Duration purgeInterval,
            String mode, Duration ackWait) {
        this(store, keyExtractor, batchSize, maxAttempts, backoffInitial, backoffMax, pollInterval, leaseDuration,
                ordering, retention, maxInFlight, relayEnabled, retentionPeriod, purgeInterval, mode, ackWait,
                DEFAULT_MAX_HOLD, null);
    }

    public OutboxConfig(String store, String keyExtractor, int batchSize, int maxAttempts, Duration backoffInitial,
            Duration backoffMax, Duration pollInterval, Duration leaseDuration, String ordering, String retention,
            int maxInFlight, boolean relayEnabled, Duration retentionPeriod, Duration purgeInterval,
            String mode, Duration ackWait, Duration maxHold, String rollbackHandler) {
        this.store = store;
        this.keyExtractor = keyExtractor;
        this.batchSize = batchSize;
        this.maxAttempts = maxAttempts;
        this.backoffInitial = backoffInitial;
        this.backoffMax = backoffMax;
        this.pollInterval = pollInterval;
        this.leaseDuration = leaseDuration;
        this.ordering = ordering;
        this.retention = retention;
        this.maxInFlight = maxInFlight;
        this.relayEnabled = relayEnabled;
        this.retentionPeriod = retentionPeriod;
        this.purgeInterval = purgeInterval;
        this.mode = mode;
        this.ackWait = ackWait;
        this.maxHold = maxHold;
        this.rollbackHandler = rollbackHandler;
    }

    private OutboxConfig withRelayDisabled() {
        return new OutboxConfig(store, keyExtractor, batchSize, maxAttempts, backoffInitial, backoffMax, pollInterval,
                leaseDuration, ordering, retention, maxInFlight, false, retentionPeriod, purgeInterval, mode, ackWait,
                maxHold, rollbackHandler);
    }

    public static OutboxConfig defaults() {
        return new OutboxConfig(null, null, 100, -1, Duration.ofSeconds(1), Duration.ofMinutes(1),
                Duration.ofSeconds(5), Duration.ofSeconds(30), "strict", "delete", 1024, true,
                Duration.ofDays(7), Duration.ofHours(1));
    }

    public static OutboxConfig from(Config config) {
        return from(config, false);
    }

    /**
     * Reads the channel's configuration.
     *
     * @param writeOnly the channel's store is write-only: the relay is disabled unless {@code outbox.relay.enabled}
     *        says otherwise, which the emitter factory then refuses
     */
    public static OutboxConfig from(Config config, boolean writeOnly) {
        if (config == null) {
            return writeOnly ? defaults().withRelayDisabled() : defaults();
        }
        String mode = mode(config);
        boolean optimistic = MODE_OPTIMISTIC.equals(mode);
        if (MODE_FALLBACK.equals(config.getOptionalValue("outbox.mode", String.class).orElse(null))) {
            log.warnf("outbox.mode=fallback is deprecated and will be removed: it now runs optimistic mode. Set"
                    + " outbox.mode=optimistic instead, and outbox.optimistic.ack-wait instead of"
                    + " outbox.fallback.timeout");
        }
        String ordering = ordering(config);
        lockedWriteLock(config); // validates the value
        if (optimistic && !"none".equals(ordering)) {
            throw new IllegalArgumentException(
                    "outbox.mode=optimistic requires outbox.ordering=none, but it is set to '" + ordering + "'");
        }
        Duration ackWait = config.getOptionalValue("outbox.optimistic.ack-wait", Duration.class)
                // The old fallback timeout played the same role: how long to wait for the broker before storing.
                .or(() -> config.getOptionalValue("outbox.fallback.timeout", Duration.class))
                .orElse(DEFAULT_ACK_WAIT);
        Duration maxHold = config.getOptionalValue("outbox.optimistic.max-hold", Duration.class)
                .orElse(DEFAULT_MAX_HOLD);
        if (ackWait.isNegative()) {
            throw new IllegalArgumentException("outbox.optimistic.ack-wait must not be negative: " + ackWait);
        }
        if (maxHold.isNegative() || maxHold.isZero()) {
            throw new IllegalArgumentException("outbox.optimistic.max-hold must be positive: " + maxHold);
        }
        requireOneOf("outbox.retention.mode", config.getOptionalValue("outbox.retention.mode", String.class).orElse("delete"),
                "delete", "keep");
        boolean relayEnabled = config.getOptionalValue("outbox.relay.enabled", Boolean.class).orElse(!writeOnly);
        if (removeAfterInsert(config) && relayEnabled) {
            // The relay needs the row: polling claims it, and the Debezium source keeps its progress in it.
            throw new IllegalArgumentException("outbox.remove-after-insert=true requires outbox.relay.enabled=false:"
                    + " the record is deleted in the transaction that writes it, so only an external change data"
                    + " capture relay, reading the transaction log, can deliver it");
        }
        if (optimistic && removeAfterInsert(config)) {
            // A held record is in the transaction log as soon as it is written: CDC would send it at once.
            throw new IllegalArgumentException("outbox.mode=optimistic does not support outbox.remove-after-insert:"
                    + " change data capture ignores the holds of optimistic mode");
        }
        return new OutboxConfig(
                config.getOptionalValue("outbox.store", String.class).orElse(null),
                config.getOptionalValue("outbox.key-extractor", String.class).orElse(null),
                config.getOptionalValue("outbox.batch-size", Integer.class).orElse(100),
                config.getOptionalValue("outbox.max-attempts", Integer.class).orElse(-1),
                config.getOptionalValue("outbox.backoff.initial", Duration.class).orElse(Duration.ofSeconds(1)),
                config.getOptionalValue("outbox.backoff.max", Duration.class).orElse(Duration.ofMinutes(1)),
                config.getOptionalValue("outbox.poll-interval", Duration.class).orElse(Duration.ofSeconds(5)),
                config.getOptionalValue("outbox.lease-duration", Duration.class).orElse(Duration.ofSeconds(30)),
                ordering,
                config.getOptionalValue("outbox.retention.mode", String.class).orElse("delete"),
                config.getOptionalValue("outbox.max-in-flight", Integer.class).orElse(1024),
                relayEnabled,
                config.getOptionalValue("outbox.retention.period", Duration.class).orElse(Duration.ofDays(7)),
                config.getOptionalValue("outbox.retention.purge-interval", Duration.class).orElse(Duration.ofHours(1)),
                mode,
                ackWait,
                maxHold,
                config.getOptionalValue("outbox.optimistic.rollback-handler", String.class).orElse(null));
    }

    /**
     * The value of {@code outbox.mode}: {@code transactional} or {@code optimistic}. The deprecated {@code fallback}
     * reads as {@code optimistic}.
     */
    public static String mode(Config config) {
        String mode = config == null ? MODE_TRANSACTIONAL
                : config.getOptionalValue("outbox.mode", String.class).orElse(MODE_TRANSACTIONAL);
        requireOneOf("outbox.mode", mode, MODE_TRANSACTIONAL, MODE_OPTIMISTIC, MODE_FALLBACK);
        return MODE_FALLBACK.equals(mode) ? MODE_OPTIMISTIC : mode;
    }

    /**
     * {@code outbox.remove-after-insert}: delete the record in the transaction that writes it. The insert stays in
     * the transaction log for an external change data capture relay, and the table stays empty.
     */
    public static boolean removeAfterInsert(Config config) {
        return config != null && config.getOptionalValue("outbox.remove-after-insert", Boolean.class).orElse(false);
    }

    /**
     * The value of {@code outbox.ordering}: {@code strict}, {@code key} or {@code none}. It defaults to {@code none}
     * in optimistic mode, which cannot keep order, and to {@code strict} otherwise.
     */
    public static String ordering(Config config) {
        // Optimistic mode cannot keep order: a stored record is sent after later direct sends.
        String ordering = config == null ? ORDERING_STRICT
                : config.getOptionalValue("outbox.ordering", String.class)
                        .orElse(MODE_OPTIMISTIC.equals(mode(config)) ? ORDERING_NONE : ORDERING_STRICT);
        requireOneOf("outbox.ordering", ordering, ORDERING_STRICT, ORDERING_KEY, ORDERING_NONE);
        return ordering;
    }

    /**
     * {@code outbox.locked-write}: lock the record's ordering scope before inserting it, so that writers of one scope
     * commit in the order they insert. Set explicitly, or else {@linkplain #lockedWriteByDefault on by default} for
     * {@code key} channels whose relay polls the table.
     * <p>
     * For the stores that serve the relay, whose relay is enabled unless {@code outbox.relay.enabled=false}.
     */
    public static boolean lockedWrite(Config config) {
        return lockedWriteSetting(config).orElseGet(() -> lockedWriteByDefault(config,
                config == null || config.getOptionalValue("outbox.relay.enabled", Boolean.class).orElse(true)));
    }

    /** The explicit {@code outbox.locked-write} of a channel, if set. */
    public static Optional<Boolean> lockedWriteSetting(Config config) {
        return config == null ? Optional.empty() : config.getOptionalValue(LOCKED_WRITE, Boolean.class);
    }

    /**
     * Whether locked writes are on when {@code outbox.locked-write} isn't set: for {@code ordering=key} channels whose
     * relay is enabled and polls the table. A relay that reads the transaction log, such as Debezium's, already sends
     * in commit order, and a disabled relay leaves ordering to whatever reads the table.
     * <p>
     * Unlike an explicit {@code true}, the default never fails startup: a store without the feature, or a lock that
     * cannot be prepared, leaves the channel unlocked with a warning.
     */
    public static boolean lockedWriteByDefault(Config config, boolean relayEnabled) {
        String source = config == null ? SOURCE_POLLING
                : config.getOptionalValue("outbox.relay.source", String.class).orElse(SOURCE_POLLING);
        return relayEnabled && ORDERING_KEY.equals(ordering(config)) && SOURCE_POLLING.equals(source);
    }

    /** {@code outbox.locked-write.lock}: {@code auto}, {@code native} or {@code table}. */
    public static String lockedWriteLock(Config config) {
        String lock = config == null ? LOCK_AUTO
                : config.getOptionalValue(LOCKED_WRITE_LOCK, String.class).orElse(LOCK_AUTO);
        requireOneOf(LOCKED_WRITE_LOCK, lock, LOCK_AUTO, LOCK_NATIVE, LOCK_TABLE);
        return lock;
    }

    private static void requireOneOf(String key, String value, String... allowed) {
        for (String candidate : allowed) {
            if (candidate.equals(value)) {
                return;
            }
        }
        throw new IllegalArgumentException(
                "Invalid value '" + value + "' for " + key + ". Allowed values: " + String.join(", ", allowed));
    }

    public Optional<String> store() {
        return Optional.ofNullable(store);
    }

    public Optional<String> keyExtractor() {
        return Optional.ofNullable(keyExtractor);
    }

    public int batchSize() {
        return batchSize;
    }

    public int maxAttempts() {
        return maxAttempts;
    }

    public Duration backoffInitial() {
        return backoffInitial;
    }

    public Duration backoffMax() {
        return backoffMax;
    }

    public Duration pollInterval() {
        return pollInterval;
    }

    public Duration leaseDuration() {
        return leaseDuration;
    }

    public String ordering() {
        return ordering;
    }

    public String retention() {
        return retention;
    }

    public int maxInFlight() {
        return maxInFlight;
    }

    public boolean relayEnabled() {
        return relayEnabled;
    }

    public Duration retentionPeriod() {
        return retentionPeriod;
    }

    public Duration purgeInterval() {
        return purgeInterval;
    }

    public boolean isKeepRetention() {
        return "keep".equals(retention);
    }

    public String mode() {
        return mode;
    }

    /** How long the commit, or {@code send()} without a JTA transaction, waits for the direct send's outcome. */
    public Duration ackWait() {
        return ackWait;
    }

    /** How long a record stays held while its direct send has no outcome, before the relay sends it. */
    public Duration maxHold() {
        return maxHold;
    }

    /** The {@code @Identifier} of the {@code OptimisticRollbackHandler} bean, if one is configured. */
    public Optional<String> rollbackHandler() {
        return Optional.ofNullable(rollbackHandler);
    }

    public boolean isOptimistic() {
        return MODE_OPTIMISTIC.equals(mode);
    }
}
