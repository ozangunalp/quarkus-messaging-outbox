package io.quarkiverse.messaging.outbox.jdbc;

/** A database failure in the JDBC store, with the channel and the operation in the message. */
public class JdbcOutboxException extends RuntimeException {

    public JdbcOutboxException(String message, Throwable cause) {
        super(message, cause);
    }

    public JdbcOutboxException(String message) {
        super(message);
    }
}
