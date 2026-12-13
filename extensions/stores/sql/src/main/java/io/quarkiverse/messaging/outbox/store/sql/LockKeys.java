package io.quarkiverse.messaging.outbox.store.sql;

import java.nio.charset.StandardCharsets;

/**
 * The lock key of a record: a 64-bit FNV-1a hash of its channel and its ordering scope. Every lock derives its own key
 * from it.
 * <p>
 * The hash, its input and the slot count are an on-disk contract: instances computing different keys don't exclude
 * each other, so changing any of them breaks rolling upgrades.
 */
public final class LockKeys {

    /** The number of rows of the lock table. */
    public static final int SLOTS = 4096;

    /** The key of the startup check. No channel has a name starting with a NUL character. */
    public static final long PROBE = hash("\u0000outbox-probe", "");

    private static final long FNV_OFFSET = 0xcbf29ce484222325L;
    private static final long FNV_PRIME = 0x100000001b3L;

    private LockKeys() {
    }

    /**
     * The hash of {@code utf8(channel) + 0x00 + utf8(scope)}. The separator keeps channel {@code a} with key
     * {@code bc} apart from channel {@code ab} with key {@code c}.
     *
     * @param scope the record's key with {@code ordering=key}, the empty string with {@code ordering=strict}
     */
    public static long hash(String channel, String scope) {
        long hash = FNV_OFFSET;
        hash = mix(hash, channel.getBytes(StandardCharsets.UTF_8));
        hash = (hash ^ 0) * FNV_PRIME;
        return mix(hash, scope.getBytes(StandardCharsets.UTF_8));
    }

    /** The row of the lock table for a hash, from 0 to {@link #SLOTS} - 1. */
    public static int slot(long hash) {
        return (int) Long.remainderUnsigned(hash, SLOTS);
    }

    /**
     * The scope a record is locked on, or {@code null} when it isn't locked.
     *
     * @param ordering the channel's {@code outbox.ordering}: {@code strict}, {@code key} or {@code none}
     * @param key the record's key, possibly {@code null}
     * @return the empty string with {@code strict}, the key with {@code key}, and {@code null} for a record without a
     *         key, which isn't ordered, or with {@code none}
     */
    public static String scope(String ordering, String key) {
        return switch (ordering) {
            case "strict" -> "";
            case "key" -> key;
            default -> null;
        };
    }

    private static long mix(long hash, byte[] bytes) {
        for (byte b : bytes) {
            hash ^= b & 0xff;
            hash *= FNV_PRIME;
        }
        return hash;
    }
}
