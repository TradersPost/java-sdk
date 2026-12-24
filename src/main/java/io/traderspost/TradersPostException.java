package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The root of everything the client throws: {@code catch (TradersPostException error)} catches all of it. It is unchecked, so a
 * call does not have to declare it. The tree:
 *
 * <pre>
 * TradersPostException
 * +-- TradersPostApiException             the API answered with an error status (any status not named below, 405 or 410 say)
 * |   +-- TradersPostBadRequestException      400
 * |   +-- TradersPostValidationException      422 (lists the refused fields)
 * |   +-- TradersPostAuthenticationException  401
 * |   +-- TradersPostPaymentRequiredException 402
 * |   +-- TradersPostPermissionException      403 (keeps the required scopes)
 * |   +-- TradersPostNotFoundException        404
 * |   +-- TradersPostConflictException        409
 * |   +-- TradersPostRateLimitException       429
 * |   +-- TradersPostServerException          5xx
 * +-- TradersPostConnectionException      no answer (refused, reset, DNS, TLS); the cause is kept
 * +-- TradersPostTimeoutException         the deadline passed, in the headers or the body; the cause is kept
 * +-- TradersPostConfigurationException   a setting of the client is wrong (no token, a bad base URL); nothing was sent
 * +-- TradersPostInvalidArgumentException an argument of a call is wrong (a required one is missing); nothing was sent
 * +-- TradersPostStreamException          a stream ended for good (close 4400, 4403 or 4409, a refused handshake)
 * </pre>
 *
 * <p>A {@code RuntimeException} or an {@code Error} that cuts off a write, from a custom {@code HttpClient} say, is thrown as it is;
 * a {@code TradersPostException} among its {@link Throwable#getSuppressed() suppressed} ones has the key and the unknown outcome.
 *
 * <p>When {@link #isOutcomeUnknown()} is true the call may have been applied: read the state, or repeat it with the same
 * idempotency key; never repeat it with a new key.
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
    private boolean retryable;
    private boolean outcomeUnknown;
    private String body;
    private String idempotencyKey;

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
    TradersPostException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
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

    /** An error that is not an answer of the API: no status, no headers; for the subclasses. */
    TradersPostException(String message, Throwable cause) {
        this(0, null, message, null, null, null, null, cause);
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
     * The id of the request ({@code X-Request-Id}): quote it to support. Null when there was no answer or it named none.
     *
     * @return the value
     */
    public String getRequestId() {
        return requestId;
    }

    /**
     * How long the API asked to wait before the call is sent again ({@code Retry-After}, in seconds or as an HTTP date); empty when
     * it did not say. The SDK never waits and retries for you: this is for the caller's decision.
     *
     * @return the value
     */
    public Optional<Duration> getRetryAfter() {
        return Optional.ofNullable(retryAfter);
    }

    /**
     * The body of the answer as text, as it came (the {@link #getProblem() problem} is it parsed); null when there was no answer
     * or no body, and for a successful (2xx) answer of an operation whose answer holds a secret (a webhook address, a stream ticket,
     * an OAuth token), whatever went wrong with it.
     *
     * @return the value
     */
    public String getBody() {
        return body;
    }

    /**
     * The {@code Idempotency-Key} the call was sent with, for a write (the one you set, or the one the client made): send the same
     * request with the same key to repeat it safely. Empty for a read, and when the exception did not come from a call.
     *
     * @return the value
     */
    public Optional<String> getIdempotencyKey() {
        return Optional.ofNullable(idempotencyKey);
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
     * Advice only: the SDK itself never retries a call, the caller decides. It is {@code true} only where sending the same call
     * again (a write with the same {@code Idempotency-Key}, see {@link #getIdempotencyKey()}) is safe: a read that was refused
     * with a 429, 502, 503 or 504 or got no answer (a timeout too); a write only where nothing can have been applied: a 429, a 503
     * with {@code Retry-After} that does not say {@code outcome_unknown} or {@code Idempotency-Key-Kept: true}, or a connection that
     * failed before the request was sent (for an order or position write: a 429 or that connection failure only, never a 503). It
     * is {@code false} for a write whose outcome is unknown (a bare 502, 503 or 504, a timeout, a connection reset, a body that
     * stalled or broke after the headers) and for every 4xx other than 429.
     *
     * <p>Sending a call again is a new call with a new {@code Idempotency-Key}, unless you set your own with
     * {@code .idempotencyKey(...)} on the request. Only that key makes a repeat safe after an unknown outcome: keep it, and send
     * the same request with it again; or read the state first.
     *
     * @return the value
     */
    public boolean isRetryable() {
        return retryable;
    }

    /**
     * Whether the call may have been applied and the SDK has no definitive answer: true only for a write (POST, PUT, PATCH, DELETE).
     * It is true after a timeout or a lost connection once the request was sent, an interrupt of the calling thread, a 2xx that could
     * not be read, a body that stalled or broke, a 408, or a bare 502, 503 or 504 (a 503 without {@code Retry-After}). For an order or
     * position write it is true after any 5xx, a 500 and a 503 with {@code Retry-After} included. For any write it is true after a 5xx
     * whose compressed body could not be read, and on any status when the answer says {@code outcome_unknown: true} or
     * {@code Idempotency-Key-Kept: true}. Otherwise it is never true for a 4xx other than 408 and the 409 below; it is never true for a
     * read or a preview (dry run), nor when the SDK's own client failed before the request was sent, and never together with
     * {@link #isRetryable()}.
     *
     * <p>When it is true the call may have been applied: read the state, or repeat it with the same idempotency key
     * ({@link #getIdempotencyKey()}); never repeat it with a new key.
     * A write answered 409 {@code idempotency_in_progress} (its key is in progress or kept), or a 409 whose body names no code, is
     * unknown too: that answer does not say whether the first call was applied.
     *
     * @return the value
     */
    public boolean isOutcomeUnknown() {
        return outcomeUnknown;
    }

    /** Sets the advice about this failure; for {@link Errors}. */
    TradersPostException retryable(boolean retryable) {
        this.retryable = retryable;
        return this;
    }

    /** Sets whether the call may have been applied; for {@link Errors}. */
    TradersPostException outcomeUnknown(boolean outcomeUnknown) {
        this.outcomeUnknown = outcomeUnknown;
        return this;
    }

    /** Sets what the call was sent with and what came back as text; for {@link Errors}. */
    TradersPostException sent(String idempotencyKey, String body) {
        this.idempotencyKey = idempotencyKey;
        this.body = body;
        return this;
    }
}
