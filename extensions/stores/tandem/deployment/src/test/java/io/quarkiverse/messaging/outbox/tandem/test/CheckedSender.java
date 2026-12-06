package io.quarkiverse.messaging.outbox.tandem.test;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.eclipse.microprofile.reactive.messaging.Channel;

import io.quarkiverse.messaging.outbox.OutboxEmitter;
import io.quarkus.test.QuarkusExtensionTest;

/** The emitter of channel {@code checked}, a Tandem channel the startup refusal tests configure. */
@ApplicationScoped
public class CheckedSender {

    @Inject
    @Channel("checked")
    OutboxEmitter<String> emitter;

    /** A Tandem channel {@code checked} with one more setting, whose startup must fail with every fragment. */
    static QuarkusExtensionTest refused(String key, String value, String... fragments) {
        return refused(new Class<?>[0], key, value, fragments);
    }

    static QuarkusExtensionTest refused(Class<?>[] classes, String key, String value, String... fragments) {
        Class<?>[] all = new Class<?>[classes.length + 1];
        all[0] = CheckedSender.class;
        System.arraycopy(classes, 0, all, 1, classes.length);
        return TandemRows.extensionTest(all)
                .overrideConfigKey("mp.messaging.outgoing.checked.connector", "outbox-write-only")
                .overrideConfigKey("mp.messaging.outgoing.checked.outbox.store", "tandem")
                .overrideConfigKey(key, value)
                .assertException(TandemRows.startupFailsWith(fragments));
    }
}
