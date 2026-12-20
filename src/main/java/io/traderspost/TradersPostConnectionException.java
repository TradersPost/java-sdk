package io.traderspost;

/**
 * No answer came: the connection failed, was reset or timed out. {@link #getStatus()} is 0. The client has already retried as
 * often as {@code maxRetries} allows; a write that was retried carried the same Idempotency-Key each time, so it was applied at
 * most once. {@link #getCause()} is the {@code java.io.IOException}.
 */
public class TradersPostConnectionException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    public TradersPostConnectionException(String message, Throwable cause) {
        super(0, null, message, null, null, null, null, cause);
    }
}
