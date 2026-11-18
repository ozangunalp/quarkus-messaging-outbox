package io.quarkiverse.messaging.outbox.kafka;

import java.util.ArrayDeque;
import java.util.concurrent.Executor;

import org.jboss.logging.Logger;

/**
 * Runs tasks one at a time, in the order they were submitted, on threads of another executor. No thread is owned,
 * so nothing has to be shut down.
 */
final class SequentialExecutor implements Executor {

    private static final Logger log = Logger.getLogger(SequentialExecutor.class);

    private final Executor delegate;
    private final ArrayDeque<Runnable> tasks = new ArrayDeque<>();
    private boolean draining;

    SequentialExecutor(Executor delegate) {
        this.delegate = delegate;
    }

    @Override
    public void execute(Runnable task) {
        synchronized (this) {
            tasks.add(task);
            if (draining) {
                return;
            }
            draining = true;
        }
        try {
            delegate.execute(this::drain);
        } catch (RuntimeException e) {
            synchronized (this) {
                draining = false;
            }
            throw e;
        }
    }

    private void drain() {
        while (true) {
            Runnable task;
            synchronized (this) {
                task = tasks.poll();
                if (task == null) {
                    draining = false;
                    return;
                }
            }
            try {
                task.run();
            } catch (Throwable t) {
                log.errorf(t, "Unexpected failure of an outbox delivery task");
            }
        }
    }
}
