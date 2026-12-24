package io.traderspost;

/**
 * No answer came: the connection failed, was reset or timed out, or the body of the answer stalled or broke after the headers
 * arrived (the {@code timeout} covers the whole answer). {@link #getStatus()} is 0. The SDK does not retry. {@link #isRetryable()} is advice: true for a read, and for a write only
 * when the connection failed before the request was sent; after anything else the write may have been applied, so repeat it
 * only with the same Idempotency-Key ({@link #getIdempotencyKey()}) or after reading the state. {@link #getCause()} is the {@code java.io.IOException}.
 *
 * <p>One case did get an answer: when an {@code onResponse} callback throws after a write the API accepted, one of these is among the
 * {@link Throwable#getSuppressed() suppressed} exceptions of what it threw, with the key, the unknown outcome and the request id.
 */
public class TradersPostConnectionException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    TradersPostConnectionException(String message, Throwable cause) {
        super(message, cause);
    }

    private TradersPostConnectionException(int status, String message, String requestId) {
        super(status, null, message, null, requestId, null, null, null);
    }

    /** The callback of an answered write threw: {@code requestId} is that of the answer. */
    static TradersPostConnectionException afterAnswer(String message, String requestId) {
        return new TradersPostConnectionException(0, message, requestId);
    }
}
