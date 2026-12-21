package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;

/** The API could not read the request (HTTP 400). A {@link TradersPostValidationException} (422) is a kind of it. */
public class TradersPostBadRequestException extends TradersPostApiException {
    private static final long serialVersionUID = 1L;

    TradersPostBadRequestException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(status, code, message, problem, requestId, retryAfter, headers, cause);
    }
}
