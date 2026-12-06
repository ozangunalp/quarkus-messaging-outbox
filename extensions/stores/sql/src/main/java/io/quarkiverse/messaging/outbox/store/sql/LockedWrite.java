package io.quarkiverse.messaging.outbox.store.sql;

import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Sets up the lock of a channel whose locked writes are on, explicitly or by default. An explicit
 * {@code outbox.locked-write=true} fails startup when its lock can't be set up; the default, on for {@code key}
 * channels, leaves the channel unlocked with a warning instead, so that an upgrade never fails startup.
 */
public final class LockedWrite {

    private LockedWrite() {
    }

    /**
     * Sets up the lock of a channel.
     *
     * @param explicit whether {@code outbox.locked-write=true} is set, rather than on by default
     * @param ordering the channel's {@code outbox.ordering}
     * @param setUp chooses the lock and prepares it, failing when it can't
     * @param warn logs a warning
     * @return the lock, or {@code null} when the default couldn't set it up
     */
    public static KeyLock setUp(String channel, boolean explicit, String ordering, Supplier<KeyLock> setUp,
            Consumer<String> warn) {
        KeyLock lock;
        try {
            lock = setUp.get();
        } catch (RuntimeException e) {
            if (explicit) {
                throw e;
            }
            warn.accept("Channel '" + channel + "' runs without locked writes, which are on by default for"
                    + " outbox.ordering=key channels: " + e.getMessage() + ". Set outbox.locked-write=false to"
                    + " silence this warning, or outbox.locked-write=true to fail startup instead");
            return null;
        }
        if ("strict".equals(ordering)) {
            warn.accept("Channel '" + channel + "' has locked writes with outbox.ordering=strict: every write of the"
                    + " channel waits until the transaction of the previous one ends. Use outbox.ordering=key when the"
                    + " records only need to be ordered per key");
        }
        return lock;
    }
}
