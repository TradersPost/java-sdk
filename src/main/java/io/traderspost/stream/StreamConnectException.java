package io.traderspost.stream;

import java.io.IOException;
import java.time.Duration;

/** A socket could not be opened. The message never holds the ticket. */
public class StreamConnectException extends IOException {
    private static final long serialVersionUID = 1L;

    private final int status;
    private final transient Duration retryAfter;

    /**
     * An error that has no HTTP answer.
     *
     * @param message what went wrong
     * @param cause the cause, or null
     */
    public StreamConnectException(String message, Throwable cause) {
        this(message, 0, null, cause);
    }

    /**
     * A handshake the server refused.
     *
     * @param message what went wrong
     * @param status the HTTP status of the answer, or 0
     * @param retryAfter the {@code Retry-After} of the answer, or null
     * @param cause the cause, or null
     */
    public StreamConnectException(String message, int status, Duration retryAfter, Throwable cause) {
        super(message, cause);
        this.status = status;
        this.retryAfter = retryAfter;
    }

    /**
     * The HTTP status of the answer to the handshake.
     *
     * @return the status, or 0 when there was none
     */
    public int getStatus() {
        return status;
    }

    /**
     * How long the server asks you to wait ({@code Retry-After}, on a 503 or a 429).
     *
     * @return the wait, or null
     */
    public Duration getRetryAfter() {
        return retryAfter;
    }
}
