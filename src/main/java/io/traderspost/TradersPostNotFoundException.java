package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;

/** The thing asked for does not exist, or is not on this account (HTTP 404). */
public class TradersPostNotFoundException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    public TradersPostNotFoundException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(status, code, message, problem, requestId, retryAfter, headers, cause);
    }
}
