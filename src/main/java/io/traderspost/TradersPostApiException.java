package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;

/** The API answered with an error status. The subclasses name the usual ones; any other status (405, 410, 413...) is an instance of this class itself, so no refusal is lost. */
public class TradersPostApiException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    TradersPostApiException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(status, code, message, problem, requestId, retryAfter, headers, cause);
    }
}
