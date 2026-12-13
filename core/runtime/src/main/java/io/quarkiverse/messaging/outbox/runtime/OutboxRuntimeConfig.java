package io.quarkiverse.messaging.outbox.runtime;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

/** Runtime settings shared by the SQL stores. The channel settings are read per channel, under {@code outbox.}. */
@ConfigMapping(prefix = "quarkus.messaging-outbox")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface OutboxRuntimeConfig {

    /** The default name of the lock table. */
    String DEFAULT_KEY_LOCK_TABLE = "outbox_key_lock";

    /**
     * The name of the lock table of locked writes ({@code outbox.locked-write}), on databases without a native lock,
     * or with {@code outbox.locked-write.lock=table}.
     */
    @WithDefault(DEFAULT_KEY_LOCK_TABLE)
    String keyLockTableName();

    /** Locked writes. */
    LockedWrite lockedWrite();

    interface LockedWrite {

        /**
         * Check at startup, once per datasource and lock, that the lock of locked writes excludes: one connection
         * takes it, and a second one must be refused. It catches a missing privilege, or a proxy or a compatible
         * database that accepts the lock without locking. Turn it off only where the check itself cannot run.
         */
        @WithDefault("true")
        boolean verify();
    }
}
