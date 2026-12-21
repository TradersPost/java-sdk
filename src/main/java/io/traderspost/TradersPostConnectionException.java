package io.traderspost;

/**
 * No answer came: the connection failed, was reset or timed out, or the body of the answer stalled or broke after the headers
 * arrived (the {@code timeout} covers the whole answer). {@link #getStatus()} is 0. The SDK does not retry. {@link #isRetryable()} is advice: true for a read, and for a write only
 * when the connection failed before the request was sent; after anything else the write may have been applied, so repeat it
 * only with the same Idempotency-Key ({@link #getIdempotencyKey()}) or after reading the state. {@link #getCause()} is the {@code java.io.IOException}.
 */
public class TradersPostConnectionException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    TradersPostConnectionException(String message, Throwable cause) {
        super(message, cause);
    }
}
