package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;

/** The token is missing, wrong, expired or revoked (HTTP 401). */
public class TradersPostAuthenticationException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    public TradersPostAuthenticationException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(status, code, message, problem, requestId, retryAfter, headers, cause);
    }
}
