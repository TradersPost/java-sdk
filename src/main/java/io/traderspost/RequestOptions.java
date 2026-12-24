package io.traderspost;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.regex.Pattern;

/**
 * Options for one call, passed as the last argument of {@code execute(...)} (or of a method that has no request): they apply to
 * that call only and leave the client as it is.
 *
 * <pre>{@code
 * client.orders().create(accountId, order).execute(RequestOptions.builder()
 *     .timeout(Duration.ofSeconds(5))
 *     .idempotencyKey("signal-4711")
 *     .header("X-Trace-Id", traceId)
 *     .onResponse(answer -> log.info("{} {}", answer.getStatusCode(), answer.getRequestId().orElse("-")))
 *     .build());
 * }</pre>
 *
 * <p>Cancelling a call is the thread's: interrupt the thread that makes it. The call ends with a
 * {@link TradersPostConnectionException} whose cause is the {@code InterruptedException}, and the interrupt flag stays set.
 *
 * <p>There is no option to retry: the SDK never retries.
 */
public final class RequestOptions {
    private static final Set<String> RESERVED = Set.of("authorization", "content-type", "accept", "user-agent", "idempotency-key");
    /** What the JDK sets itself and refuses from a caller. */
    private static final Set<String> RESTRICTED = Set.of("connection", "content-length", "expect", "host", "upgrade");
    /** A token of HTTP (RFC 9110): what a header can be named. */
    private static final Pattern NAME = Pattern.compile("[!#$%&'*+.^_`|~0-9A-Za-z-]+");

    private final Duration timeout;
    private final String idempotencyKey;
    private final Map<String, String> headers;
    private final Consumer<ResponseMetadata> onResponse;

    private RequestOptions(Builder builder) {
        this.timeout = builder.timeout;
        this.idempotencyKey = builder.idempotencyKey;
        this.headers = Collections.unmodifiableMap(new LinkedHashMap<>(builder.headers));
        this.onResponse = builder.onResponse;
    }

    /**
     * A builder of options; nothing is set until you say so.
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Options that only set the timeout of the call.
     *
     * @param timeout the deadline of this call
     * @return the options
     */
    public static RequestOptions withTimeout(Duration timeout) {
        return builder().timeout(timeout).build();
    }

    /**
     * The deadline of this call, headers and body; null to use the one of the client.
     *
     * @return the value
     */
    public Duration getTimeout() {
        return timeout;
    }

    /**
     * The idempotency key of this call (a write); null to use the automatic one.
     *
     * @return the value
     */
    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    /**
     * The extra request headers.
     *
     * @return the headers, by name
     */
    public Map<String, String> getHeaders() {
        return headers;
    }

    /**
     * The callback that receives the status, headers and request id of the final answer, or null.
     *
     * @return the value
     */
    public Consumer<ResponseMetadata> getOnResponse() {
        return onResponse;
    }

    /** Builds {@link RequestOptions}. */
    public static final class Builder {
        private Duration timeout;
        private String idempotencyKey;
        private final Map<String, String> headers = new LinkedHashMap<>();
        private Consumer<ResponseMetadata> onResponse;

        private Builder() {
        }

        /**
         * The deadline of this call, covering the headers and the body. It overrides the timeout of the client.
         *
         * @param timeout a positive duration
         * @return this builder
         * @throws TradersPostInvalidArgumentException when it is not positive
         */
        public Builder timeout(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isZero() || timeout.isNegative()) {
                throw new TradersPostInvalidArgumentException("The timeout of a call must be positive.");
            }
            this.timeout = GuardedHttpClient.capped(timeout);
            return this;
        }

        /**
         * The idempotency key of this write, in place of the automatic one. A read does not take one: the call throws a
         * {@link TradersPostInvalidArgumentException} before anything is sent.
         *
         * @param idempotencyKey your key
         * @return this builder
         */
        public Builder idempotencyKey(String idempotencyKey) {
            this.idempotencyKey = sendable(Objects.requireNonNull(idempotencyKey, "idempotencyKey"), "The idempotencyKey");
            return this;
        }

        /**
         * An extra request header (a trace id, for example). {@code Authorization}, {@code Content-Type}, {@code Accept}, {@code User-Agent} and
         * {@code Idempotency-Key} are the SDK's: use {@link #idempotencyKey(String)} for the key, and the {@code userAgentSuffix} of the client builder for the User-Agent.
         *
         * @param name the header name
         * @param value the value
         * @return this builder
         * @throws TradersPostInvalidArgumentException for one of the five headers above, a name that is not an HTTP token, a header the JDK sets itself
         *     ({@code Host}, {@code Content-Length}, {@code Connection}, {@code Expect}, {@code Upgrade}), a name that starts {@code X-TradersPost-}, or a value that cannot be sent
         */
        public Builder header(String name, String value) {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(value, "value");
            if (RESERVED.contains(name.toLowerCase(Locale.ROOT))) {
                throw new TradersPostInvalidArgumentException("The header " + name + " is the SDK's and cannot be set per call"
                    + (name.equalsIgnoreCase("Idempotency-Key") ? ": use idempotencyKey(...)." : "."));
            }
            String lower = name.toLowerCase(Locale.ROOT);
            if (!NAME.matcher(name).matches()) {
                throw new TradersPostInvalidArgumentException("A header name must be an HTTP token (letters, digits and -_.): nothing was sent.");
            }
            if (RESTRICTED.contains(lower) || lower.startsWith("x-traderspost-")) {
                throw new TradersPostInvalidArgumentException("The header " + name + " cannot be set per call.");
            }
            this.headers.put(name, sendable(value, "The header " + name));
            return this;
        }

        /**
         * A callback that receives the status, headers and request id of the final answer, before the call returns or throws.
         * What it throws goes on as it is. When the API had refused the call, its {@code TradersPostApiException} comes with it as suppressed; after a
         * write it accepted, a {@code TradersPostConnectionException} with the idempotency key and the request id does.
         *
         * @param onResponse the callback
         * @return this builder
         */
        public Builder onResponse(Consumer<ResponseMetadata> onResponse) {
            this.onResponse = onResponse;
            return this;
        }

        /**
         * The options.
         *
         * @return the options
         */
        public RequestOptions build() {
            return new RequestOptions(this);
        }
    }

    /**
     * A value of a header that can be sent, refused without showing it: a line break would add a header, and the JDK fails on other characters while it sends,
     * which reads as an unknown outcome.
     */
    static String sendable(String value, String what) {
        if (value != null && !value.chars().allMatch(c -> c >= 0x20 && c < 0x7f)) {
            throw new TradersPostInvalidArgumentException(what + " cannot be sent in a header (printable ASCII only): nothing was sent.");
        }
        return value;
    }
}
