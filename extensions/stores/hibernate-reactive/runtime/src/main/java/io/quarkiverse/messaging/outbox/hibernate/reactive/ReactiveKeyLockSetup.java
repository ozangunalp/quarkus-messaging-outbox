package io.quarkiverse.messaging.outbox.hibernate.reactive;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.StringJoiner;
import java.util.function.Function;
import java.util.function.Supplier;

import org.hibernate.reactive.mutiny.Mutiny;

import io.quarkiverse.messaging.outbox.store.sql.KeyLock;
import io.quarkiverse.messaging.outbox.store.sql.KeyLockProbe;
import io.quarkiverse.messaging.outbox.store.sql.KeyLockTable;
import io.quarkiverse.messaging.outbox.store.sql.LockKeys;
import io.quarkiverse.messaging.outbox.store.sql.LockStatement;
import io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle;
import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;

/**
 * What {@code KeyLockSetup} does on JDBC connections, with stateless sessions of Hibernate Reactive: create and seed
 * the lock table when the lock uses it, then check that the lock excludes. Runs at startup, blocking the calling
 * thread, which must not be an event loop.
 */
final class ReactiveKeyLockSetup {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    private ReactiveKeyLockSetup() {
    }

    static void prepare(Mutiny.SessionFactory sf, Vertx vertx, KeyLock lock, String channel, String where,
            boolean createTable, String createHint, boolean verify) {
        try {
            if (!lock.isNative()) {
                await(vertx, () -> prepareTable(sf, lock, channel, where, createTable, createHint));
            }
            if (verify) {
                boolean excludes = await(vertx, () -> excludes(sf, lock, channel, where));
                if (!excludes) {
                    throw new IllegalStateException("The lock of channel '" + channel + "', " + lock.description()
                            + ", does not exclude on " + where + ": a second connection took it while the first held"
                            + " it. A proxy may not pass it through, or the database may accept it without locking."
                            + " Set outbox.locked-write.lock=table, or quarkus.messaging-outbox.locked-write.verify=false"
                            + " if the check itself cannot run there");
                }
            }
        } catch (IllegalStateException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new IllegalStateException("Cannot prepare the locked writes of channel '" + channel + "' on " + where
                    + ": " + e.getMessage(), e);
        }
    }

    private static Uni<Void> prepareTable(Mutiny.SessionFactory sf, KeyLock lock, String channel, String where,
            boolean createTable, String createHint) {
        String table = lock.table();
        return exists(sf, table).chain(exists -> {
            if (exists) {
                return Uni.createFrom().voidItem();
            }
            if (!createTable) {
                return Uni.createFrom().failure(new IllegalStateException("The lock table " + table
                        + " of locked writes is missing on " + where + ", used by channel '" + channel + "'. Create it"
                        + " and its " + LockKeys.SLOTS + " rows with the script in the documentation (Locked writes),"
                        + " or " + createHint));
            }
            return sf.withStatelessTransaction(session -> {
                Uni<Void> chain = Uni.createFrom().voidItem();
                for (String sql : lock.createTable()) {
                    chain = chain.chain(() -> session.createNativeQuery(sql).executeUpdate().replaceWithVoid());
                }
                return chain;
            })
                    // Another instance starting at the same time may have created it first.
                    .onFailure().recoverWithUni(e -> exists(sf, table).chain(created -> created
                            ? Uni.createFrom().voidItem()
                            : Uni.createFrom().failure(e)));
        }).chain(() -> seed(sf, table)
                .onFailure().recoverWithUni(e -> count(sf, table).chain(count -> count == LockKeys.SLOTS
                        ? Uni.createFrom().voidItem()
                        : Uni.createFrom().failure(new IllegalStateException("The lock table " + table + " on " + where
                                + ", used by channel '" + channel + "', is missing rows, and they cannot be inserted: "
                                + e.getMessage() + ". Insert them with the script in the documentation (Locked writes)",
                                e)))));
    }

    private static Uni<Boolean> exists(Mutiny.SessionFactory sf, String table) {
        return sf.withStatelessTransaction(session -> session.createNativeQuery(KeyLockTable.existsSql(table))
                .getResultList())
                .replaceWith(true)
                .onFailure().recoverWithItem(false);
    }

    private static Uni<Long> count(Mutiny.SessionFactory sf, String table) {
        return sf.withStatelessTransaction(session -> session.createNativeQuery(KeyLockTable.countSql(table))
                .getSingleResult()
                .map(count -> ((Number) count).longValue()));
    }

    /** Inserts the missing rows, in multi-row inserts of {@link KeyLockTable#BATCH} rows. */
    private static Uni<Void> seed(Mutiny.SessionFactory sf, String table) {
        return count(sf, table).chain(count -> count == LockKeys.SLOTS ? Uni.createFrom().voidItem()
                : sf.withStatelessTransaction(session -> session.createNativeQuery(KeyLockTable.slotsSql(table))
                        .getResultList()
                        .chain(rows -> {
                            Set<Integer> present = new HashSet<>();
                            for (Object row : rows) {
                                present.add(((Number) row).intValue());
                            }
                            List<Integer> missing = KeyLockTable.missing(present);
                            Uni<Void> chain = Uni.createFrom().voidItem();
                            for (int from = 0; from < missing.size(); from += KeyLockTable.BATCH) {
                                List<Integer> batch = missing.subList(from,
                                        Math.min(from + KeyLockTable.BATCH, missing.size()));
                                StringJoiner values = new StringJoiner(", ");
                                batch.forEach(slot -> values.add("(" + slot + ")"));
                                String sql = "insert into " + table + " (slot) values " + values;
                                chain = chain.chain(() -> session.createNativeQuery(sql).executeUpdate()
                                        .replaceWithVoid());
                            }
                            return chain;
                        })));
    }

    /** Connection A takes the lock; connection B, trying it without waiting, must be refused. Both roll back. */
    private static Uni<Boolean> excludes(Mutiny.SessionFactory sf, KeyLock lock, String channel, String where) {
        return withSession(sf, a -> withSession(sf, b -> a.withTransaction(txA -> {
            txA.markForRollback();
            LockStatement lockA = lock.lock(LockKeys.PROBE);
            Uni<List<Object>> taken = lockA.call()
                    ? HibernateReactiveOutboxStore.nativeQuery(a, lockA).executeUpdate().replaceWith(List.<Object> of(1))
                    : HibernateReactiveOutboxStore.nativeQuery(a, lockA).getResultList();
            return taken
                    .onFailure().transform(e -> new IllegalStateException("Channel '" + channel + "' cannot take "
                            + lock.description() + " on " + where + ": " + e.getMessage() + lock.requirements(), e))
                    .chain(granted -> granted.isEmpty()
                            ? Uni.createFrom().failure(new IllegalStateException(lock.notGranted(LockKeys.PROBE)))
                            : b.withTransaction(txB -> {
                                txB.markForRollback();
                                return tryLock(b, lock.tryLock(LockKeys.PROBE));
                            }).onFailure().recoverWithItem(true));
        })));
    }

    private static Uni<Boolean> tryLock(Mutiny.StatelessSession session, LockStatement statement) {
        if (statement.call()) {
            // Refused when it fails, which the caller recovers as refused.
            return HibernateReactiveOutboxStore.nativeQuery(session, statement).executeUpdate().replaceWith(false);
        }
        return HibernateReactiveOutboxStore.nativeQuery(session, statement).getResultList()
                .map(rows -> !KeyLockProbe.granted(rows.isEmpty() ? null : rows.get(0)));
    }

    private static <T> Uni<T> withSession(Mutiny.SessionFactory sf, Function<Mutiny.StatelessSession, Uni<T>> work) {
        return sf.openStatelessSession().chain(session -> work.apply(session)
                .onTermination().call(session::close));
    }

    /** Subscribes on a Vert.x context of its own, as Hibernate Reactive requires, and waits for the result. */
    private static <T> T await(Vertx vertx, Supplier<Uni<? extends T>> work) {
        Context context = VertxContext.createNewDuplicatedContext(vertx.getOrCreateContext());
        VertxContextSafetyToggle.setContextSafe(context, true);
        return Uni.createFrom().<T> deferred(work)
                .runSubscriptionOn(command -> context.runOnContext(ignored -> command.run()))
                .await().atMost(TIMEOUT);
    }
}
