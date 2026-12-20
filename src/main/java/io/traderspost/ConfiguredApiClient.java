package io.traderspost;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.traderspost.internal.ApiClient;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * The generated {@link ApiClient} set up for this SDK: the token, the User-Agent, the timeout, and one {@link RetryingHttpClient}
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
            return value == null ? "{}".getBytes(StandardCharsets.UTF_8) : super.writeValueAsBytes(value);
        }
    }

    private final HttpClient http;
    private final HttpClient owned;
    private final HttpClient base;

    ConfiguredApiClient(String token, String baseUrl, String userAgent, Duration timeout, int maxRetries, HttpClient httpClient) {
        super();
        updateBaseUri(baseUrl.replaceAll("/+$", ""));
        setObjectMapper(new BodyMapper(createDefaultObjectMapper()));
        setReadTimeout(timeout);
        setRequestInterceptor(request -> request
            .header("Authorization", "Bearer " + token)
            .header("User-Agent", userAgent));
        this.owned = httpClient != null ? null : HttpClient.newBuilder().connectTimeout(timeout).build();
        this.base = httpClient != null ? httpClient : owned;
        this.http = new RetryingHttpClient(httpClient != null ? httpClient : owned, maxRetries, URI.create(baseUrl).getHost());
    }

    /** The token to use: the one given, else {@code TRADERSPOST_TOKEN}; there is no silent empty one. */
    static String token(String given) {
        String token = given != null ? given : System.getenv(TradersPostClient.TOKEN_ENVIRONMENT_VARIABLE);
        if (token == null || token.trim().isEmpty()) {
            throw new IllegalArgumentException("No TradersPost API token: pass one to the client (builder().token(...)) or set the "
                + TradersPostClient.TOKEN_ENVIRONMENT_VARIABLE + " environment variable.");
        }
        return token.trim();
    }

    /** The address to use: the one given, else {@code TRADERSPOST_BASE_URL}, else production; it must be an http(s) URL with a host. */
    static String baseUrl(String given) {
        String environment = System.getenv(TradersPostClient.BASE_URL_ENVIRONMENT_VARIABLE);
        String url = given != null ? given : environment != null && !environment.trim().isEmpty() ? environment : TradersPostClient.DEFAULT_BASE_URL;
        URI uri;
        try {
            uri = URI.create(url.trim());
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("The base URL is not a URL: " + url, invalid);
        }
        if (uri.getHost() == null || uri.getScheme() == null || !(uri.getScheme().equals("http") || uri.getScheme().equals("https"))) {
            throw new IllegalArgumentException("The base URL must be an http or https URL with a host, like https://api.traderspost.io: " + url);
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
