package io.quarkiverse.messaging.outbox.store.sql;

import java.util.List;

/**
 * One statement of a lock, with {@code ?} placeholders, and its parameters.
 * <p>
 * A lock statement returns one row when the lock is granted. It waits for the lock, and fails, or returns no row, when
 * it isn't granted. A try statement returns at once: one row whose first column is {@code false} or {@code 0} when the
 * lock is refused, or a failure.
 */
public record LockStatement(String sql, List<Object> parameters) {

    public LockStatement(String sql, Object... parameters) {
        this(sql, List.of(parameters));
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
