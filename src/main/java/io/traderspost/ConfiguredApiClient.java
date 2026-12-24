package io.traderspost;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.traderspost.internal.ApiClient;
import io.traderspost.model.CreateOrderInput;
import io.traderspost.model.ModifyOrderInput;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Iterator;
import java.util.function.Supplier;

/**
 * The generated {@link ApiClient} set up for this SDK: the token, the User-Agent, the timeout, and one {@link GuardedHttpClient}
 * (over the caller's {@code HttpClient}, if it gave one) shared by every call. Immutable once built, so one client serves any
 * number of threads.
 */
final class ConfiguredApiClient extends ApiClient {
    /** Answers {@code {}} for a body that was not set (the generated code writes the JSON {@code null}, which the API refuses). */
    private static final class BodyMapper extends ObjectMapper {
        private static final long serialVersionUID = 1L;

        BodyMapper(ObjectMapper from) {
            super(from);
        }

        @Override
        public ObjectMapper copy() {
            return new BodyMapper(this);
        }

        @Override
        public byte[] writeValueAsBytes(Object value) throws JsonProcessingException {
            if (value == null) {
                return "{}".getBytes(StandardCharsets.UTF_8);
            }
            if (value instanceof CreateOrderInput || value instanceof ModifyOrderInput) {
                // Null says nothing in an order: a member set to null and one left out are the same order, so a repeat with its
                // idempotency key sends the same bytes. (In a strategy setting null does say something: it clears the setting.)
                JsonNode order = valueToTree(value);
                dropNulls(order);

                return super.writeValueAsBytes(order);
            }

            return super.writeValueAsBytes(value);
        }

        private static void dropNulls(JsonNode node) {
            if (node.isObject()) {
                for (Iterator<JsonNode> members = node.elements(); members.hasNext(); ) {
                    JsonNode member = members.next();
                    if (member.isNull()) {
                        members.remove();
                    } else {
                        dropNulls(member);
                    }
                }
            }
        }
    }

    private final HttpClient http;
    private final HttpClient owned;
    private final HttpClient base;

    ConfiguredApiClient(Supplier<String> tokens, String baseUrl, String userAgent, Duration timeout, HttpClient httpClient) {
        super();
        if (httpClient != null && httpClient.followRedirects() != HttpClient.Redirect.NEVER) {
            throw new TradersPostConfigurationException("The HttpClient must not follow redirects (HttpClient.Redirect.NEVER): an order, its key and the token are never sent to another address.");
        }
        // Refused now: the JDK would refuse it on every request, and a stream would ask again for ever.
        sendable(userAgent, "The userAgentSuffix cannot be sent in a header (printable ASCII only).");
        timeout = GuardedHttpClient.capped(timeout);
        updateBaseUri(baseUrl.replaceAll("/+$", ""));
        setObjectMapper(new BodyMapper(createDefaultObjectMapper()));
        setReadTimeout(timeout);
        setRequestInterceptor(request -> {
            // Asked for here, before anything is sent: a failure is thrown to the caller, and no write is left unknown.
            request.header("Authorization", "Bearer " + tokens.get()).header("User-Agent", userAgent);
            RequestOptions options = CallContext.current();
            if (options != null) {
                options.getHeaders().forEach(request::setHeader);
                if (options.getTimeout() != null) {
                    request.timeout(options.getTimeout());
                }
                if (options.getIdempotencyKey() != null) {
                    request.setHeader("Idempotency-Key", options.getIdempotencyKey());
                }
            }
        });
        this.owned = httpClient != null ? null : HttpClient.newBuilder().connectTimeout(timeout).build();
        this.base = httpClient != null ? httpClient : owned;
        this.http = new GuardedHttpClient(httpClient != null ? httpClient : owned, URI.create(baseUrl), httpClient == null);
    }

    /** The token to use: the one given, else {@code TRADERSPOST_TOKEN}; there is no silent empty one. */
    static String token(String given) {
        String token = given != null ? given : System.getenv(TradersPostClient.TOKEN_ENVIRONMENT_VARIABLE);
        if (token == null || token.trim().isEmpty()) {
            throw new TradersPostConfigurationException("No TradersPost API token: pass one to the client (builder().token(...)) or set the "
                + TradersPostClient.TOKEN_ENVIRONMENT_VARIABLE + " environment variable.");
        }
        return sendable(token.trim(), "The token cannot be sent in a header: nothing was sent.");
    }

    /** A header value, refused without showing it when it cannot be one: the JDK quotes the value it refuses. */
    private static String sendable(String value, String refusal) {
        if (!value.chars().allMatch(c -> c >= 0x20 && c < 0x7f)) {
            throw new TradersPostConfigurationException(refusal);
        }
        return value;
    }

    /** The token of each request: the fixed one, or what the caller's provider answers then. Exactly one of the two. */
    static Supplier<String> tokens(String given, Supplier<String> provider) {
        if (provider == null) {
            String fixed = token(given);
            return () -> fixed;
        }
        if (given != null) {
            throw new TradersPostConfigurationException("Pass either a token or a token provider to the client, not both.");
        }
        return () -> provided(provider);
    }

    private static String provided(Supplier<String> provider) {
        String token;
        try {
            token = provider.get();
        } catch (RuntimeException failure) {
            throw new TradersPostConfigurationException("The token provider failed (" + failure.getClass().getSimpleName() + "): nothing was sent.", failure);
        }
        if (token == null || token.trim().isEmpty()) {
            throw new TradersPostConfigurationException("The token provider gave no token: nothing was sent.");
        }
        return sendable(token.trim(), "The token provider gave a value that cannot be sent in a header: nothing was sent.");
    }

    /** The address to use: the one given, else production (never an environment variable: a stray one could send a trading token elsewhere); it must be an http(s) URL with a host. */
    static String baseUrl(String given) {
        String url = given != null ? given : TradersPostClient.DEFAULT_BASE_URL;
        // The address is never shown: it may carry credentials.
        URI uri;
        try {
            uri = URI.create(url.trim());
        } catch (IllegalArgumentException invalid) {
            // Not the cause: the message of it quotes the address.
            throw new TradersPostConfigurationException("The base URL is not a URL.");
        }
        if (uri.getHost() == null || !("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
            || uri.getRawUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw new TradersPostConfigurationException("The base URL must be an http or https URL with a host and without user information, a query or a fragment, like https://api.traderspost.io.");
        }
        return url.trim().replaceAll("/+$", "");
    }

    /** Ends the threads of the HTTP client the SDK made (JDK 21 and later; nothing to do before, or for a client you passed in). */
    void close() {
        if (owned == null) {
            return;
        }
        try {
            HttpClient.class.getMethod("close").invoke(owned);
        } catch (ReflectiveOperationException | RuntimeException notAvailable) {
            // Before JDK 21 the client has no close; its threads end when it is garbage collected.
        }
    }

    /** The plain {@code HttpClient} (yours, or the one the SDK made), for the WebSockets of a stream: they are not retried like requests. */
    HttpClient webSocketClient() {
        return base;
    }

    @Override
    public HttpClient getHttpClient() {
        return http;
    }
}
