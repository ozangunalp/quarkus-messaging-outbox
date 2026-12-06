package io.quarkiverse.messaging.outbox.store.sql;

import java.util.List;

/**
 * One statement of a lock, with {@code ?} placeholders, and its parameters.
 * <p>
 * A query returns one row when the lock is granted. It waits for the lock, and fails, or returns no row, when it isn't
 * granted. A try query returns at once: one row whose first column is {@code false} or {@code 0} when the lock is
 * refused, or a failure.
 * <p>
 * A {@linkplain #call call}, such as a procedure call or an anonymous block, returns nothing: it succeeds when the lock
 * is granted and fails when it isn't, the try form as the waiting one.
 *
 * @param call whether the statement is a call, run with {@code execute}, rather than a query
 */
public record LockStatement(String sql, List<Object> parameters, boolean call) {

    /** A query; see {@link LockStatement}. */
    public LockStatement(String sql, Object... parameters) {
        this(sql, List.of(parameters), false);
    }

    /** A call; see {@link LockStatement}. */
    public static LockStatement call(String sql, Object... parameters) {
        return new LockStatement(sql, List.of(parameters), true);
    }

    /** The statement with numbered placeholders, {@code ?1}, {@code ?2}, for the native queries of Hibernate. */
    public String numberedSql() {
        StringBuilder numbered = new StringBuilder(sql.length() + 4);
        int index = 0;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            numbered.append(c);
            if (c == '?') {
                numbered.append(++index);
            }
        }
        return numbered.toString();
    }
}
