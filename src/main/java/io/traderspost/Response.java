package io.traderspost;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * What the API answered to a call that succeeded, with the metadata that {@code execute()} leaves out: the status, the headers
 * (the request id, the rate limit, whether the answer is the replay of an earlier call with the same Idempotency-Key). Get one
 * with {@code executeWithResponse()} on a request.
 *
 * @param <T> the type of the body, the same as {@code execute()} answers
 */
public final class Response<T> {
    private final int statusCode;
    private final Map<String, List<String>> headers;
    private final T body;

    Response(int statusCode, Map<String, List<String>> headers, T body) {
        this.statusCode = statusCode;
        Map<String, List<String>> visible = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (headers != null) {
            headers.forEach((name, values) -> {
                if (!name.startsWith(":")) {
                    visible.put(name, values);
                }
            });
        }
        this.headers = Collections.unmodifiableMap(visible);
        this.body = body;
    }

    /**
     * What {@code execute()} answers.
     *
     * @return the body
     */
    public T getBody() {
        return body;
    }

    /**
     * The HTTP status.
     *
     * @return the status
     */
    public int getStatusCode() {
        return statusCode;
    }

    /**
     * The response headers; the names are not case sensitive.
     *
     * @return the headers
     */
    public Map<String, List<String>> getHeaders() {
        return headers;
    }

    /**
     * The first value of a header.
     *
     * @param name the name of the header
     * @return its value, if the answer has it
     */
    public Optional<String> getHeader(String name) {
        List<String> values = headers.get(name);
        return values == null || values.isEmpty() ? Optional.empty() : Optional.of(values.get(0));
    }

    /**
     * The id of the request ({@code X-Request-Id}), to quote to support.
     *
     * @return the id, if the answer has one
     */
    public Optional<String> getRequestId() {
        return getHeader("X-Request-Id");
    }

    /**
     * Whether this is the stored answer of an earlier call with the same Idempotency-Key ({@code Idempotent-Replayed: true}), so
     * the call was not done again.
     *
     * @return true for a replay
     */
    public boolean isIdempotentReplayed() {
        return getHeader("Idempotent-Replayed").map("true"::equalsIgnoreCase).orElse(false);
    }

    @Override
    public String toString() {
        return "Response[" + statusCode + ", " + body + "]";
    }
}
