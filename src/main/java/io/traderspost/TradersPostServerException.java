package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;

/** TradersPost or a broker failed (HTTP 5xx). The SDK does not retry; {@link #isRetryable()} advises whether sending the same call again is safe. An order or position write answered with any 5xx may have been applied: {@link #isOutcomeUnknown()} is true. */
public class TradersPostServerException extends TradersPostApiException {
    private static final long serialVersionUID = 1L;

    TradersPostServerException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(status, code, message, problem, requestId, retryAfter, headers, cause);
    }
}
