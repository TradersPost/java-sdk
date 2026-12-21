package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;

/** Too many requests (HTTP 429). {@link #getRetryAfter()} says how long to wait. The SDK does not wait or retry: the caller does, after {@link #getRetryAfter()}. */
public class TradersPostRateLimitException extends TradersPostApiException {
    private static final long serialVersionUID = 1L;

    TradersPostRateLimitException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(status, code, message, problem, requestId, retryAfter, headers, cause);
    }
}
