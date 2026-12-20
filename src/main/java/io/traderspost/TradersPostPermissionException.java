package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;

/** The token may not do this: a scope it lacks or a resource it may not touch (HTTP 403), or the plan of the account does not include the API (HTTP 402). */
public class TradersPostPermissionException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    public TradersPostPermissionException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(status, code, message, problem, requestId, retryAfter, headers, cause);
    }
}
