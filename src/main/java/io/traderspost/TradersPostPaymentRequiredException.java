package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;

/** The plan of the account does not include this (HTTP 402). */
public class TradersPostPaymentRequiredException extends TradersPostApiException {
    private static final long serialVersionUID = 1L;

    TradersPostPaymentRequiredException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(status, code, message, problem, requestId, retryAfter, headers, cause);
    }
}
