package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Everything the client throws for a call that did not succeed. It is unchecked, so a call does not have to declare it, and it is
 * the one type to catch: {@code catch (TradersPostException error)}. The subclasses say what went wrong
 * ({@link TradersPostAuthenticationException}, {@link TradersPostPermissionException}, {@link TradersPostNotFoundException},
 * {@link TradersPostConflictException}, {@link TradersPostValidationException}, {@link TradersPostRateLimitException},
 * {@link TradersPostServerException}, {@link TradersPostConnectionException}); any other refusal is a plain
 * {@code TradersPostException}.
 *
 * <p>The message is the {@code detail} of the problem the API answered (its {@code title} when it has none). It never holds
 * the response headers or body, so it is safe to log; read {@link #getProblem()} and {@link #getHeaders()} for those.
 */
public class TradersPostException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final int status;
    private final String code;
    private final transient Problem problem;
    private final String requestId;
    private final Duration retryAfter;
    private final Map<String, List<String>> headers;

    /**
     * @param status the HTTP status, or 0 when there was no response
     * @param code the {@code code} of the problem ({@code not_found}, {@code validation_failed}...), or null
     * @param message what to tell a person
     * @param problem the problem body the API answered, or null
     * @param requestId the id of the request, to quote to support, or null
     * @param retryAfter how long the API asks to wait, or null
     * @param headers the response headers, or null
     * @param cause what went wrong underneath, or null
     */
    public TradersPostException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(message, cause);
        this.status = status;
        this.code = code;
        this.problem = problem;
        this.requestId = requestId;
        this.retryAfter = retryAfter;
        Map<String, List<String>> visible = new LinkedHashMap<>();
        if (headers != null) {
            headers.map().forEach((name, values) -> {
                if (!name.startsWith(":")) {
                    visible.put(name, values);
                }
            });
        }
        this.headers = Collections.unmodifiableMap(visible);
    }

    /**
     * The HTTP status of the answer; 0 when there was none ({@link TradersPostConnectionException}).
     *
     * @return the value
     */
    public int getStatus() {
        return status;
    }

    /**
     * The API's problem code ({@code not_found}, {@code validation_failed}, {@code rate_limited}...), or null when it sent none.
     *
     * @return the value
     */
    public String getCode() {
        return code;
    }

    /**
     * The {@code application/problem+json} body the API answered, parsed; null when there was no body or it was not a problem.
     *
     * @return the value
     */
    public Problem getProblem() {
        return problem;
    }

    /**
     * The id of the request ({@code X-Request-Id}): quote it to support. Null when there was no answer.
     *
     * @return the value
     */
    public String getRequestId() {
        return requestId;
    }

    /**
     * How long the API asked to wait before trying again ({@code Retry-After}); null when it did not say.
     *
     * @return the value
     */
    public Duration getRetryAfter() {
        return retryAfter;
    }

    /**
     * The response headers, by lower-case name; empty when there was no answer.
     *
     * @return the value
     */
    public Map<String, List<String>> getHeaders() {
        return headers;
    }

    /**
     * Whether trying the same call again may work: no answer came, the API is rate limiting, or it failed on its side. The client
     * has already retried such a call as often as {@code maxRetries} allows before it throws.
     */
    public boolean isRetryable() {
        return status == 0 || status == 429 || status == 502 || status == 503 || status == 504;
    }
}
