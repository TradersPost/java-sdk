package io.traderspost;

import java.net.http.HttpHeaders;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * What came back with the final answer of a call: the status, the headers and the request id. It is what a
 * {@link RequestOptions.Builder#onResponse(java.util.function.Consumer) response callback} receives, for an answer that succeeded and
 * for an error answer alike; the body is read by the call itself.
 */
public final class ResponseMetadata {
    private final int statusCode;
    private final Map<String, List<String>> headers;

    ResponseMetadata(int statusCode, HttpHeaders headers) {
        this.statusCode = statusCode;
        Map<String, List<String>> visible = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        headers.map().forEach((name, values) -> {
            if (!name.startsWith(":") && !isMarker(name)) {
                visible.put(name, values);
            }
        });
        this.headers = Collections.unmodifiableMap(visible);
    }

    /** The headers the SDK adds to an answer for itself. */
    private static boolean isMarker(String name) {
        return name.equalsIgnoreCase(GuardedHttpClient.REPEATABLE) || name.equalsIgnoreCase(GuardedHttpClient.KEY_SENT)
            || name.equalsIgnoreCase(GuardedHttpClient.OUTCOME_UNKNOWN);
    }

    /**
     * The HTTP status of the answer.
     *
     * @return the status
     */
    public int getStatusCode() {
        return statusCode;
    }

    /**
     * The response headers, looked up without regard to case.
     *
     * @return the headers
     */
    public Map<String, List<String>> getHeaders() {
        return headers;
    }

    /**
     * The first value of a header, looked up without regard to case.
     *
     * @param name the header name
     * @return the value, or empty when the answer has none
     */
    public Optional<String> getHeader(String name) {
        List<String> values = headers.get(name);
        return values == null || values.isEmpty() ? Optional.empty() : Optional.of(values.get(0));
    }

    /**
     * The id of the request ({@code X-Request-Id}): quote it to support.
     *
     * @return the id, or empty when the answer has none
     */
    public Optional<String> getRequestId() {
        return getHeader("X-Request-Id");
    }

    @Override
    public String toString() {
        return "ResponseMetadata[" + statusCode + "]";
    }
}
