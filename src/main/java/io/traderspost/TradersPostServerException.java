package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;

/** TradersPost or a broker failed (HTTP 5xx). The client has already retried 502, 503 and 504 as often as {@code maxRetries} allows. */
public class TradersPostServerException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    public TradersPostServerException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(status, code, message, problem, requestId, retryAfter, headers, cause);
    }
}
