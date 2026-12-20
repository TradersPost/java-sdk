package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;

/** Too many requests (HTTP 429). {@link #getRetryAfter()} says how long to wait. The client has already waited and retried as often as {@code maxRetries} allows. */
public class TradersPostRateLimitException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    public TradersPostRateLimitException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(status, code, message, problem, requestId, retryAfter, headers, cause);
    }
}
