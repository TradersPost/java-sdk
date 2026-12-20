package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;

/** The call conflicts with the state of the account, or reuses an Idempotency-Key whose first call is still running or may have been applied (HTTP 409). */
public class TradersPostConflictException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    public TradersPostConflictException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(status, code, message, problem, requestId, retryAfter, headers, cause);
    }
}
