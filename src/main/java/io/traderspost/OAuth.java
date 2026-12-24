package io.traderspost;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.traderspost.internal.RetryAfter;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The sign-in of an app that acts for other people (OAuth 2.1, the authorization code flow with PKCE): it builds the authorization
 * request, reads the redirect, trades the code for tokens and renews them. It needs no token and no {@link TradersPostClient}: pass
 * the access token it returns to {@link TradersPostClient#builder()}. It is safe for concurrent use.
 *
 * <pre>{@code
 * OAuth oauth = OAuth.builder().clientId(clientId).build();
 * AuthorizationRequest request = oauth.newAuthorizationRequest("https://app.example/callback", Scope.defaults(), null, null);
 * // keep request.getState() and request.getCodeVerifier(), then send the person to request.getUrl()
 * String code = OAuth.parseCallback(redirectedTo, request.getState(), issuer);
 * TokenSet tokens = oauth.exchange(code, "https://app.example/callback", request.getCodeVerifier());
 * }</pre>
 *
 * <p>Every address is https, except http for the machine you are on (localhost, 127.0.0.1, [::1]); an address with user information, whitespace, a control character or a backslash is refused. The helpers send no bearer token, follow no redirect (a token request carries a secret, and is never repeated at another
 * address) and read at most 1 MiB of an answer (a larger one is a {@code bad_response}). Errors of an endpoint are a {@link TradersPostOAuthException}; failing to reach it
 * is a {@link TradersPostConnectionException} or a {@link TradersPostTimeoutException}; a wrong argument or setting is a
 * {@link TradersPostInvalidArgumentException} or a {@link TradersPostConfigurationException}. Nothing a helper throws shows a token
 * or a secret.
 */
public final class OAuth {
    /** The sign-in page of the production API. */
    public static final String DEFAULT_AUTHORIZATION_URL = "https://app.traderspost.io/oauth/authorize";

    /** The most of an answer of an OAuth endpoint that is read: they are small, and a larger one is not one of theirs. */
    static final int BODY_LIMIT = 1 << 20;

    /** The longest wait or lifetime taken from an answer, in seconds (ten years): a larger or hostile number is cut to this. */
    static final long MAX_SECONDS = 315360000L;

    private static final Pattern VERIFIER = Pattern.compile("^[A-Za-z0-9\\-._~]{43,128}$");
    private static final Pattern RESOURCE_METADATA = Pattern.compile("resource_metadata=\"([^\"]+)\"", Pattern.CASE_INSENSITIVE);
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final ObjectMapper MAPPER = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Pattern SCHEME = Pattern.compile("^[A-Za-z][A-Za-z0-9+.\\-]*:");

    /** The longest timeout that is taken: a larger one is cut to this (one hour). */
    static final Duration MAX_TIMEOUT = Duration.ofSeconds(3600);

    /** Ends reads that outlast their deadline: closing the stream wakes the thread that waits in it. */
    private static final ScheduledExecutorService WATCHDOG = watchdog();
    private static final ExecutorService READERS = Executors.newCachedThreadPool(task -> {
        Thread thread = new Thread(task, "traderspost-oauth-body");
        thread.setDaemon(true);
        return thread;
    });

    private static ScheduledExecutorService watchdog() {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, task -> {
            Thread thread = new Thread(task, "traderspost-oauth-deadline");
            thread.setDaemon(true);
            return thread;
        });
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    private final String baseUrl;
    private final String clientId;
    private final String clientSecret;
    private final ClientAuthMethod clientAuth;
    private final HttpClient http;
    private final Duration timeout;
    private final String authorizationEndpoint;
    private final String tokenEndpoint;
    private final String registrationEndpoint;

    private OAuth(Builder builder) {
        // Not trimmed: a space or a newline around the address is a mistake to report, not to hide. Only an address that was not set (null) is the default; an empty one is refused.
        String base = builder.baseUrl == null ? TradersPostClient.DEFAULT_BASE_URL : builder.baseUrl;
        this.baseUrl = base.replaceAll("/+$", "");
        requireSecureAddress(this.baseUrl, "The base URL of the OAuth helpers");
        if (this.baseUrl.indexOf('?') >= 0 || this.baseUrl.indexOf('#') >= 0) {
            throw new TradersPostConfigurationException("The base URL of the OAuth helpers takes no query and no fragment: the paths of the endpoints are added to it.");
        }
        if (builder.timeout == null || builder.timeout.isZero() || builder.timeout.isNegative()) {
            throw new TradersPostConfigurationException("The timeout must be positive.");
        }
        this.timeout = builder.timeout.compareTo(MAX_TIMEOUT) > 0 ? MAX_TIMEOUT : builder.timeout;
        this.clientId = builder.clientId;
        this.clientSecret = builder.clientSecret == null || builder.clientSecret.isEmpty() ? null : builder.clientSecret;
        ClientAuthMethod method = builder.clientAuth;
        if (method == null) {
            method = clientSecret == null ? ClientAuthMethod.NONE : ClientAuthMethod.CLIENT_SECRET_POST;
        }
        if (method != ClientAuthMethod.NONE && clientSecret == null) {
            throw new TradersPostConfigurationException("The client authentication method " + method.getValue() + " needs a client secret.");
        }
        this.clientAuth = method;
        if (builder.httpClient != null && builder.httpClient.followRedirects() != HttpClient.Redirect.NEVER) {
            throw new TradersPostConfigurationException("The HttpClient of the OAuth helpers must not follow redirects (HttpClient.Redirect.NEVER): a token request carries a secret and is never repeated at another address.");
        }
        this.http = builder.httpClient != null ? builder.httpClient
            : HttpClient.newBuilder().connectTimeout(timeout).followRedirects(HttpClient.Redirect.NEVER).build();
        this.authorizationEndpoint = explicitSecureAddress(builder.authorizationEndpoint, "The sign-in page");
        this.tokenEndpoint = explicitSecureAddress(builder.tokenEndpoint, "The token endpoint");
        this.registrationEndpoint = explicitSecureAddress(builder.registrationEndpoint, "The registration endpoint");
    }

    /**
     * The settings of the helpers.
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /** Whether an address is {@code https}, or {@code http} for the machine this runs on ({@code localhost}, {@code 127.0.0.1}, {@code [::1]}). */
    private static boolean isSecure(URI uri) {
        String scheme = uri.getScheme();
        String host = uri.getHost();
        if (scheme == null || host == null) {
            return false;
        }
        if (scheme.equalsIgnoreCase("https")) {
            return true;
        }
        String name = host.toLowerCase(Locale.ROOT);
        return scheme.equalsIgnoreCase("http") && (name.equals("localhost") || name.equals("127.0.0.1") || name.equals("[::1]"));
    }

    /** Whether an address has a whitespace, a control character or a backslash: no URL parser agrees on where such an address goes. */
    private static boolean hasForbiddenCharacter(String address) {
        for (int i = 0; i < address.length(); i++) {
            char c = address.charAt(i);
            if (c <= 0x20 || c == 0x7f || c == '\\') {
                return true;
            }
        }
        return false;
    }

    /** The host and port of an address, never its user information; empty when it has no host. */
    private static String hostAndPort(URI uri) {
        String host = uri.getHost();
        if (host == null) {
            return "";
        }
        return uri.getPort() < 0 ? host : host + ":" + uri.getPort();
    }

    /**
     * The address as a URI when it is an acceptable one, else null. The reason is never printed with the address, which can carry a
     * password.
     */
    private static URI secureUri(String address) {
        if (address == null || hasForbiddenCharacter(address)) {
            return null;
        }
        URI uri;
        try {
            uri = new URI(address);
        } catch (URISyntaxException invalid) {
            return null;
        }
        return uri.getRawUserInfo() == null && isSecure(uri) ? uri : null;
    }

    private static void requireSecureAddress(String address, String what) {
        if (secureUri(address) == null) {
            String where = "";
            try {
                if (address != null && !hasForbiddenCharacter(address)) {
                    String shown = hostAndPort(new URI(address));
                    where = shown.isEmpty() ? "" : ": " + shown;
                }
            } catch (URISyntaxException unreadable) {
                where = "";
            }
            throw new TradersPostConfigurationException(what + " must be an https address (http only for localhost, 127.0.0.1 or [::1]) with a host and without user information, spaces, control characters or backslashes" + where);
        }
    }

    /** An address that was set must be an acceptable one, an empty text included; null is an address that was not set. */
    private static String explicitSecureAddress(String address, String what) {
        if (address == null) {
            return null;
        }
        requireSecureAddress(address, what);
        return address;
    }

    private static String optionalSecureAddress(String address, String what) {
        if (address == null || address.isEmpty()) {
            return null;
        }
        requireSecureAddress(address, what);
        return address;
    }

    private static boolean blank(String value) {
        return value == null || value.trim().isEmpty();
    }

    @Override
    public String toString() {
        return "OAuth{baseUrl=" + baseUrl + ", clientId=" + clientId + ", clientAuth=" + clientAuth + "}";
    }

    /** The settings of {@link OAuth}: the app, and the server it talks to. */
    public static final class Builder {
        private String baseUrl;
        private String clientId;
        private String clientSecret;
        private ClientAuthMethod clientAuth;
        private HttpClient httpClient;
        private Duration timeout = TradersPostClient.DEFAULT_TIMEOUT;
        private String authorizationEndpoint;
        private String tokenEndpoint;
        private String registrationEndpoint;

        private Builder() {
        }

        /**
         * The API address; default {@code https://api.traderspost.io}. The token and registration endpoints are found under it unless named.
         *
         * @param baseUrl the address: https, or http for the machine you are on (localhost, 127.0.0.1, [::1]); no user information
         * @return this builder
         */
        public Builder baseUrl(String baseUrl) {
            this.baseUrl = baseUrl;
            return this;
        }

        /**
         * The app: a registered id, or the https address of its client metadata document.
         *
         * @param clientId the id
         * @return this builder
         */
        public Builder clientId(String clientId) {
            this.clientId = clientId;
            return this;
        }

        /**
         * The secret of a confidential app; leave it out for a public one. Keep it out of source control.
         *
         * @param clientSecret the secret
         * @return this builder
         */
        public Builder clientSecret(String clientSecret) {
            this.clientSecret = clientSecret;
            return this;
        }

        /**
         * How the secret is sent. Default: {@link ClientAuthMethod#CLIENT_SECRET_POST} when there is a secret, else {@link ClientAuthMethod#NONE}.
         *
         * @param clientAuth the method
         * @return this builder
         */
        public Builder clientAuth(ClientAuthMethod clientAuth) {
            this.clientAuth = clientAuth;
            return this;
        }

        /**
         * The {@code java.net.http.HttpClient} to send with, for a proxy or TLS settings of your own, or a fake in a test. It must not
         * follow redirects (its default does not). Default: a new client with a connect timeout of {@code timeout}.
         *
         * @param httpClient the client to send with
         * @return this builder
         */
        public Builder httpClient(HttpClient httpClient) {
            this.httpClient = httpClient;
            return this;
        }

        /**
         * How long one request may take to answer in full, headers and body; default {@link TradersPostClient#DEFAULT_TIMEOUT}. It must
         * be positive, and a longer one than one hour (3600 seconds) is taken as one hour.
         *
         * @param timeout the time one request may take
         * @return this builder
         */
        public Builder timeout(Duration timeout) {
            this.timeout = timeout;
            return this;
        }

        /**
         * The sign-in page, when it is not the one derived from the base URL.
         *
         * @param authorizationEndpoint the address
         * @return this builder
         */
        public Builder authorizationEndpoint(String authorizationEndpoint) {
            this.authorizationEndpoint = authorizationEndpoint;
            return this;
        }

        /**
         * The token endpoint, when it is not {@code /oauth/token} under the base URL.
         *
         * @param tokenEndpoint the address
         * @return this builder
         */
        public Builder tokenEndpoint(String tokenEndpoint) {
            this.tokenEndpoint = tokenEndpoint;
            return this;
        }

        /**
         * The registration endpoint, when it is not {@code /oauth/register} under the base URL.
         *
         * @param registrationEndpoint the address
         * @return this builder
         */
        public Builder registrationEndpoint(String registrationEndpoint) {
            this.registrationEndpoint = registrationEndpoint;
            return this;
        }

        /**
         * Takes the endpoints the server announced (see {@link OAuth#discover()}). An endpoint the server left out or left blank does
         * not replace one you set: your own value stays.
         *
         * @param metadata what the server said about itself
         * @return this builder
         * @throws TradersPostConfigurationException when the issuer or an endpoint is not an https address (http is allowed for localhost, 127.0.0.1 and [::1])
         */
        public Builder withMetadata(OAuthMetadata metadata) {
            // The server's own words are held to the same rule as the settings: https, or a loopback address.
            optionalSecureAddress(metadata.getIssuer(), "The issuer of the server");
            if (!blank(metadata.getAuthorizationEndpoint())) {
                this.authorizationEndpoint = optionalSecureAddress(metadata.getAuthorizationEndpoint(), "The sign-in page of the server");
            }
            if (!blank(metadata.getTokenEndpoint())) {
                this.tokenEndpoint = optionalSecureAddress(metadata.getTokenEndpoint(), "The token endpoint of the server");
            }
            if (!blank(metadata.getRegistrationEndpoint())) {
                this.registrationEndpoint = optionalSecureAddress(metadata.getRegistrationEndpoint(), "The registration endpoint of the server");
            }
            return this;
        }

        @Override
        public String toString() {
            return "OAuth.Builder{baseUrl=" + (baseUrl == null ? null : baseUrl.replaceFirst("//[^/?#]*@", "//***@")) + ", clientId=" + clientId + ", clientAuth=" + clientAuth + "}";
        }

        /**
         * Makes the helpers.
         *
         * @return the helpers
         * @throws TradersPostConfigurationException for a base URL or endpoint that is not an https address (http is allowed for localhost, 127.0.0.1 and [::1]), a secret method without a secret, or an HttpClient that follows redirects
         */
        public OAuth build() {
            return new OAuth(this);
        }
    }

    // ---- discovery ----

    /**
     * Reads the authorization server's description from the API host ({@code /.well-known/oauth-authorization-server}, RFC 8414).
     *
     * @return what the server says about itself
     * @throws TradersPostOAuthException with {@link TradersPostOAuthException#BAD_RESPONSE} when the document has no {@code issuer}, or its issuer is not equal, character for character, to the base URL it was read from (RFC 8414 section 3.3; the base URL has no trailing slash)
     */
    public OAuthMetadata discover() {
        Answer answer = get(baseUrl + "/.well-known/oauth-authorization-server");
        OAuthMetadata metadata = new OAuthMetadata(object(answer));
        String issuer = metadata.getIssuer();
        if (issuer == null || issuer.isEmpty()) {
            throw new TradersPostOAuthException(TradersPostOAuthException.BAD_RESPONSE, "the server description has no issuer", answer.status, null, null, null);
        }
        if (!issuer.equals(baseUrl)) {
            throw new TradersPostOAuthException(TradersPostOAuthException.BAD_RESPONSE, "the server description names another issuer than the address it was read from: the issuer must equal the base URL exactly, without a trailing slash", answer.status, null, null, null);
        }
        return metadata;
    }

    /**
     * Reads the API's description as a resource ({@code /.well-known/oauth-protected-resource}, RFC 9728).
     *
     * @return what the API says about itself
     */
    public ProtectedResourceMetadata protectedResource() {
        return protectedResourceAt(baseUrl + "/.well-known/oauth-protected-resource");
    }

    /**
     * Reads it from the address a 401 named (see {@link #resourceMetadataUrl(String)}).
     *
     * @param metadataUrl the address
     * @return what the API says about itself
     */
    public ProtectedResourceMetadata protectedResourceAt(String metadataUrl) {
        return new ProtectedResourceMetadata(object(get(metadataUrl)));
    }

    /**
     * The {@code resource_metadata} of the {@code WWW-Authenticate} header of a 401 or 403 (RFC 9728), where a client that knows only the
     * API finds its authorization server. The exception of a call has the header in {@link TradersPostException#getHeaders()}.
     *
     * @param wwwAuthenticate the header, or null
     * @return the address, or empty when the header does not carry one
     */
    public static Optional<String> resourceMetadataUrl(String wwwAuthenticate) {
        if (wwwAuthenticate == null) {
            return Optional.empty();
        }
        Matcher match = RESOURCE_METADATA.matcher(wwwAuthenticate);
        return match.find() ? Optional.of(match.group(1)) : Optional.empty();
    }

    // ---- registration ----

    /**
     * Makes an app ({@code POST /oauth/register}, RFC 7591), with no login and no review.
     *
     * @param name shown on the approval screen, up to 100 characters; null to leave it out
     * @param redirectUris 1 to 20 addresses: https, http on a loopback host, or a private-use scheme such as {@code com.example.app:/oauth2redirect}
     * @param clientAuth {@link ClientAuthMethod#NONE} (a public app that uses PKCE; null means this) or {@link ClientAuthMethod#CLIENT_SECRET_POST} (a confidential app that gets a secret)
     * @return the app; its secret is in the answer once
     * @throws TradersPostInvalidArgumentException when there is no redirect URI, or the method is not one of the two
     */
    public RegisteredClient register(String name, List<String> redirectUris, ClientAuthMethod clientAuth) {
        if (redirectUris == null || redirectUris.isEmpty()) {
            throw new TradersPostInvalidArgumentException("An app needs at least one redirect URI.");
        }
        ClientAuthMethod method = clientAuth == null ? ClientAuthMethod.NONE : clientAuth;
        if (method != ClientAuthMethod.NONE && method != ClientAuthMethod.CLIENT_SECRET_POST) {
            throw new TradersPostInvalidArgumentException("An app registers with the client authentication method none or client_secret_post.");
        }
        ObjectNode payload = MAPPER.createObjectNode();
        ArrayNode uris = payload.putArray("redirect_uris");
        redirectUris.forEach(uris::add);
        payload.put("token_endpoint_auth_method", method.getValue());
        if (name != null && !name.isEmpty()) {
            payload.put("client_name", name);
        }
        String body;
        try {
            body = MAPPER.writeValueAsString(payload);
        } catch (IOException unexpected) {
            throw new TradersPostInvalidArgumentException("The registration could not be written.", unexpected);
        }
        String endpoint = registrationEndpoint != null && !registrationEndpoint.isEmpty() ? registrationEndpoint : baseUrl + "/oauth/register";
        Map<String, String> headers = Collections.singletonMap("Content-Type", "application/json");
        RegisteredClient registered = new RegisteredClient(object(send("POST", endpoint, headers, body)));
        if (registered.getClientId() == null || registered.getClientId().isEmpty()) {
            throw new TradersPostOAuthException(TradersPostOAuthException.BAD_RESPONSE, "the registration answer has no client_id");
        }
        return registered;
    }

    /**
     * Registering with the same method as {@link #register(String, List, ClientAuthMethod)}, as a public app.
     *
     * @param name shown on the approval screen, or null
     * @param redirectUris 1 to 20 addresses
     * @return the app
     */
    public RegisteredClient register(String name, List<String> redirectUris) {
        return register(name, redirectUris, ClientAuthMethod.NONE);
    }

    // ---- PKCE ----

    /**
     * A random PKCE code verifier (RFC 7636): 43 characters of the unreserved set, from 32 random bytes of a {@link SecureRandom}.
     *
     * @return the verifier
     */
    public static String newCodeVerifier() {
        return randomToken(32);
    }

    /**
     * The S256 challenge of a verifier: the Base64 URL encoding, without padding, of its SHA-256.
     *
     * @param verifier the verifier
     * @return the challenge
     */
    public static String codeChallenge(String verifier) {
        try {
            byte[] sum = MessageDigest.getInstance("SHA-256").digest(verifier.getBytes(StandardCharsets.US_ASCII));
            return Base64.getUrlEncoder().withoutPadding().encodeToString(sum);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("Every Java platform has SHA-256.", impossible);
        }
    }

    private static String randomToken(int bytes) {
        byte[] raw = new byte[bytes];
        RANDOM.nextBytes(raw);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw);
    }

    // ---- authorization request ----

    /**
     * Builds the authorization request with S256 PKCE and a random state. It sends nothing. The sign-in page is the production one
     * unless the helpers name another ({@link Builder#withMetadata(OAuthMetadata)}).
     *
     * @param redirectUri where the person comes back to: one the app registered, exactly
     * @param scopes the permissions to ask for; null or empty leaves {@code scope} out, so the server asks for the read scopes only ({@code read:account}, {@code read:trading}); {@link Scope#defaults()} is the usual choice
     * @param state ties the answer to this request; null or empty makes a random one (the better choice)
     * @param resource the API address (RFC 8707); the server accepts only {@code https://api.traderspost.io}, with or without the trailing slash, so leave it out (null) unless a server asks
     * @return the page to send the person to, and what to keep until they come back
     * @throws TradersPostInvalidArgumentException when the app has no client id, there is no redirect URI, or the server is not the production one and its sign-in page is not known
     */
    public AuthorizationRequest newAuthorizationRequest(String redirectUri, Collection<Scope> scopes, String state, String resource) {
        if (clientId == null || clientId.isEmpty()) {
            throw new TradersPostInvalidArgumentException("An authorization request needs the clientId of the app.");
        }
        if (redirectUri == null || redirectUri.isEmpty()) {
            throw new TradersPostInvalidArgumentException("An authorization request needs a redirect URI.");
        }
        String endpoint = authorizationEndpoint;
        if (endpoint == null || endpoint.isEmpty()) {
            if (!baseUrl.equals(TradersPostClient.DEFAULT_BASE_URL)) {
                throw new TradersPostInvalidArgumentException("Another server than " + TradersPostClient.DEFAULT_BASE_URL + " says where its sign-in page is: use discover() and withMetadata().");
            }
            endpoint = DEFAULT_AUTHORIZATION_URL;
        }
        String verifier = newCodeVerifier();
        String chosenState = state == null || state.isEmpty() ? randomToken(24) : state;
        Map<String, String> query = new LinkedHashMap<>();
        query.put("response_type", "code");
        query.put("client_id", clientId);
        query.put("redirect_uri", redirectUri);
        if (scopes != null && !scopes.isEmpty()) {
            query.put("scope", Scope.join(scopes));
        }
        query.put("state", chosenState);
        query.put("code_challenge", codeChallenge(verifier));
        query.put("code_challenge_method", "S256");
        if (resource != null && !resource.isEmpty()) {
            query.put("resource", resource);
        }
        String separator = endpoint.contains("?") ? "&" : "?";
        return new AuthorizationRequest(endpoint + separator + form(query), chosenState, verifier);
    }

    /**
     * The authorization request with a random state and no resource.
     *
     * @param redirectUri where the person comes back to
     * @param scopes the permissions to ask for ({@link Scope#defaults()} is the usual choice); null or empty leaves {@code scope} out
     * @return the request
     */
    public AuthorizationRequest newAuthorizationRequest(String redirectUri, Collection<Scope> scopes) {
        return newAuthorizationRequest(redirectUri, scopes, null, null);
    }

    // ---- redirect ----

    /**
     * Reads the address the person came back to and returns the authorization code. It refuses, before anything else, a redirect whose
     * state is not the one of the request ({@link TradersPostOAuthException#STATE_MISMATCH}) or whose {@code iss} is not the issuer of
     * the authorization server ({@link TradersPostOAuthException#ISSUER_MISMATCH}, RFC 9207); then it throws the server's own refusal
     * ({@code access_denied} when the person said no) or, when there is none, returns the code. The code works once. The address may
     * use a custom scheme ({@code com.example.app:/oauth2redirect?code=...}).
     *
     * @param callbackUrl the address the person came back to
     * @param state the state of the request ({@link AuthorizationRequest#getState()})
     * @param issuer the {@code issuer} of the server ({@link OAuthMetadata#getIssuer()})
     * @return the code
     * @throws TradersPostInvalidArgumentException when the state or the issuer is empty, or the address is not one
     * @throws TradersPostOAuthException for a redirect that is not the answer to the request, a refusal, or no code
     */
    public static String parseCallback(String callbackUrl, String state, String issuer) {
        if (state == null || state.isEmpty() || issuer == null || issuer.isEmpty()) {
            throw new TradersPostInvalidArgumentException("parseCallback needs the state of the request and the issuer of the server.");
        }
        String url = callbackUrl == null ? "" : callbackUrl;
        for (int i = 0; i < url.length(); i++) {
            if (url.charAt(i) <= 0x20 || url.charAt(i) == 0x7f) {
                throw new TradersPostInvalidArgumentException("The redirect is not an address.");
            }
        }
        if (!SCHEME.matcher(url).find()) {
            throw new TradersPostInvalidArgumentException("The redirect is not an absolute address.");
        }
        // The query is read from the raw text, not from a parsed URI: an opaque custom-scheme address has no query in a URI, and a
        // bad percent escape must not turn the person's refusal into an argument error.
        int question = url.indexOf('?');
        int hash = url.indexOf('#');
        String raw = question < 0 || (hash >= 0 && hash < question) ? "" : url.substring(question + 1, hash < 0 ? url.length() : hash);
        Map<String, List<String>> query = parseQuery(raw);
        if (!single(query, "state", state)) {
            throw new TradersPostOAuthException(TradersPostOAuthException.STATE_MISMATCH, "the redirect does not belong to the sign-in that was started, so it was ignored");
        }
        if (!single(query, "iss", issuer)) {
            throw new TradersPostOAuthException(TradersPostOAuthException.ISSUER_MISMATCH, "the redirect came from another authorization server than " + issuer);
        }
        String error = first(query, "error");
        if (error != null && !error.isEmpty()) {
            throw new TradersPostOAuthException(error, first(query, "error_description"));
        }
        List<String> codes = query.get("code");
        if (codes == null || codes.size() != 1 || codes.get(0).isEmpty()) {
            throw new TradersPostOAuthException(TradersPostOAuthException.MISSING_CODE, codes != null && codes.size() > 1 ? "the redirect carries more than one code" : "the redirect carries no code");
        }
        return codes.get(0);
    }

    /** Whether a parameter is there exactly once and equals the wanted value; compares without stopping at the first difference. */
    private static boolean single(Map<String, List<String>> query, String name, String wanted) {
        List<String> values = query.get(name);
        if (values != null && values.size() > 1) {
            return false;
        }
        return sameSecret(values == null ? null : values.get(0), wanted);
    }

    private static String first(Map<String, List<String>> query, String name) {
        List<String> values = query.get(name);
        return values == null ? null : values.get(0);
    }

    /** Compares without stopping at the first difference. A missing value is the empty one. */
    private static boolean sameSecret(String given, String wanted) {
        return MessageDigest.isEqual((given == null ? "" : given).getBytes(StandardCharsets.UTF_8), wanted.getBytes(StandardCharsets.UTF_8));
    }

    /** Every value of each name, in order. A bad percent escape stays as written, as PHP and the browsers leave it. */
    private static Map<String, List<String>> parseQuery(String raw) {
        Map<String, List<String>> values = new LinkedHashMap<>();
        if (raw.isEmpty()) {
            return values;
        }
        for (String pair : raw.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            int equals = pair.indexOf('=');
            String name = lenientDecode(equals < 0 ? pair : pair.substring(0, equals));
            String value = equals < 0 ? "" : lenientDecode(pair.substring(equals + 1));
            values.computeIfAbsent(name, key -> new ArrayList<>()).add(value);
        }
        return values;
    }

    /** The form decoding of a query part: {@code +} is a space, a valid {@code %XX} is its byte, anything else is itself; bytes are read as UTF-8. */
    private static String lenientDecode(String text) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(text.length());
        int i = 0;
        while (i < text.length()) {
            char c = text.charAt(i);
            if (c == '+') {
                out.write(' ');
                i++;
            } else if (c == '%' && i + 2 < text.length() && hex(text.charAt(i + 1)) >= 0 && hex(text.charAt(i + 2)) >= 0) {
                out.write(hex(text.charAt(i + 1)) * 16 + hex(text.charAt(i + 2)));
                i += 3;
            } else {
                int point = text.codePointAt(i);
                byte[] bytes = new String(Character.toChars(point)).getBytes(StandardCharsets.UTF_8);
                out.write(bytes, 0, bytes.length);
                i += Character.charCount(point);
            }
        }
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }

    private static int hex(char c) {
        return Character.digit(c, 16) >= 0 && c < 128 ? Character.digit(c, 16) : -1;
    }

    // ---- tokens ----

    /**
     * Trades the code for tokens. A code works once: using it again is an {@code invalid_grant} that also revokes what it issued.
     *
     * <p>After an interrupt, a timeout, a connection error or an answer that cannot be used (a 5xx of a proxy, no JSON, too large) the
     * code counts as spent: do not send it again; the person signs in again.</p>
     *
     * @param code the code of the redirect ({@link #parseCallback})
     * @param redirectUri the one of the authorization request, exactly
     * @param codeVerifier the one of the {@link AuthorizationRequest}: 43 to 128 characters of A-Z a-z 0-9 - . _ ~
     * @param resource optional (RFC 8707), as in the request; null to leave it out
     * @return the tokens
     * @throws TradersPostInvalidArgumentException when an argument is missing or the verifier is malformed; nothing is sent
     * @throws TradersPostOAuthException when the server refuses
     */
    public TokenSet exchange(String code, String redirectUri, String codeVerifier, String resource) {
        if (code == null || code.isEmpty() || redirectUri == null || redirectUri.isEmpty()) {
            throw new TradersPostInvalidArgumentException("An exchange needs the code and the redirect URI.");
        }
        if (codeVerifier == null || !VERIFIER.matcher(codeVerifier).matches()) {
            throw new TradersPostInvalidArgumentException("The code verifier must be 43 to 128 characters of A-Z a-z 0-9 - . _ ~");
        }
        Map<String, String> form = new LinkedHashMap<>();
        form.put("grant_type", "authorization_code");
        form.put("code", code);
        form.put("redirect_uri", redirectUri);
        form.put("code_verifier", codeVerifier);
        if (resource != null && !resource.isEmpty()) {
            form.put("resource", resource);
        }
        return token(form, null);
    }

    /**
     * {@link #exchange(String, String, String, String)} without a resource.
     *
     * @param code the code of the redirect
     * @param redirectUri the one of the authorization request
     * @param codeVerifier the one of the authorization request
     * @return the tokens
     */
    public TokenSet exchange(String code, String redirectUri, String codeVerifier) {
        return exchange(code, redirectUri, codeVerifier, null);
    }

    /**
     * Renews the access token. The refresh token rotates: store the one in the result. A server that answers none keeps the old one
     * valid, so the result carries it.
     *
     * <p>After an interrupt, a timeout, a connection error or an answer that cannot be used (a 5xx of a proxy, no JSON, too large) the
     * refresh token counts as spent: do not send it again; the person signs in again.</p>
     *
     * @param refreshToken the refresh token
     * @param scopes asks for fewer scopes than the grant has (the new access token carries only those); null or empty keeps them all
     * @param resource optional (RFC 8707); null to leave it out
     * @return the tokens
     * @throws TradersPostInvalidArgumentException when there is no refresh token
     * @throws TradersPostOAuthException when the server refuses
     */
    public TokenSet refresh(String refreshToken, Collection<Scope> scopes, String resource) {
        List<String> names = new ArrayList<>();
        if (scopes != null) {
            scopes.forEach(scope -> names.add(scope.getValue()));
        }
        return refreshWithScopeNames(refreshToken, names, resource);
    }

    /**
     * {@link #refresh(String, Collection, String)} with the scopes as the server writes them, for one this SDK does not know yet.
     *
     * @param refreshToken the refresh token
     * @param scopeNames the scopes, such as {@code read:account}; null or empty keeps them all
     * @param resource optional (RFC 8707); null to leave it out
     * @return the tokens
     */
    public TokenSet refreshWithScopeNames(String refreshToken, Collection<String> scopeNames, String resource) {
        if (refreshToken == null || refreshToken.isEmpty()) {
            throw new TradersPostInvalidArgumentException("A refresh needs the refresh token.");
        }
        Map<String, String> form = new LinkedHashMap<>();
        form.put("grant_type", "refresh_token");
        form.put("refresh_token", refreshToken);
        if (scopeNames != null && !scopeNames.isEmpty()) {
            form.put("scope", String.join(" ", scopeNames));
        }
        if (resource != null && !resource.isEmpty()) {
            form.put("resource", resource);
        }
        return token(form, refreshToken);
    }

    /**
     * {@link #refresh(String, Collection, String)} keeping every scope, with no resource.
     *
     * @param refreshToken the refresh token
     * @return the tokens
     */
    public TokenSet refresh(String refreshToken) {
        return refresh(refreshToken, null, null);
    }

    private TokenSet token(Map<String, String> form, String previousRefresh) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Content-Type", "application/x-www-form-urlencoded");
        switch (clientAuth) {
            case CLIENT_SECRET_BASIC:
                // The id is in the Basic header, and Basic and a secret in the body are never both.
                String credentials = encode(clientId == null ? "" : clientId) + ":" + encode(clientSecret);
                headers.put("Authorization", "Basic " + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
                break;
            case CLIENT_SECRET_POST:
                form.put("client_id", clientId == null ? "" : clientId);
                form.put("client_secret", clientSecret);
                break;
            default:
                form.put("client_id", clientId == null ? "" : clientId);
                break;
        }
        String endpoint = tokenEndpoint != null && !tokenEndpoint.isEmpty() ? tokenEndpoint : baseUrl + "/oauth/token";
        Answer answer = send("POST", endpoint, headers, form(form));
        JsonNode json = object(answer);
        String accessToken = OAuthMetadata.text(json, "access_token");
        if (accessToken == null || accessToken.isEmpty()) {
            throw new TradersPostOAuthException(TradersPostOAuthException.BAD_RESPONSE, "the token answer has no access_token", answer.status, null, null, null);
        }
        String tokenType = OAuthMetadata.text(json, "token_type");
        if (tokenType != null && tokenType.isEmpty()) {
            tokenType = null; // an empty type is no type: accepted as bearer
        }
        if (tokenType != null && !tokenType.equalsIgnoreCase("bearer")) {
            throw new TradersPostOAuthException(TradersPostOAuthException.BAD_RESPONSE, "the token answer is not a bearer token", answer.status, null, null, null);
        }
        String refreshToken = OAuthMetadata.text(json, "refresh_token");
        if (refreshToken == null || refreshToken.isEmpty()) {
            refreshToken = previousRefresh;
        }
        String scope = OAuthMetadata.text(json, "scope");
        List<String> scopes = new ArrayList<>();
        if (scope != null) {
            for (String name : scope.trim().split("\\s+")) {
                if (!name.isEmpty()) {
                    scopes.add(name);
                }
            }
        }
        Double expiresIn = seconds(json.get("expires_in"));
        Instant now = Instant.now();
        // A lifetime of 0 or less is a token that is expired now, not one that never expires.
        Instant expiresAt = expiresIn == null ? null : (expiresIn <= 0 ? now : now.plusMillis((long) (expiresIn * 1000)));
        return new TokenSet(accessToken, tokenType == null ? "Bearer" : tokenType, refreshToken, scopes, expiresAt);
    }

    /**
     * A number of seconds from a JSON number or a numeric string, at most {@link #MAX_SECONDS}; null for an absent, null, NaN, infinite
     * or unreadable value, which means no expiry. A zero or negative number is returned as it is: the token is already expired.
     */
    private static Double seconds(JsonNode node) {
        double value;
        if (node != null && node.isNumber()) {
            value = node.doubleValue();
        } else if (node != null && node.isTextual()) {
            try {
                value = Double.parseDouble(node.asText().trim());
            } catch (NumberFormatException unreadable) {
                return null;
            }
        } else {
            return null;
        }
        if (Double.isNaN(value) || value == Double.POSITIVE_INFINITY) {
            return null;
        }
        return Math.min(value, (double) MAX_SECONDS);
    }

    // ---- encoding ----

    private static String form(Map<String, String> values) {
        StringBuilder out = new StringBuilder();
        for (Map.Entry<String, String> entry : values.entrySet()) {
            if (out.length() > 0) {
                out.append('&');
            }
            out.append(encode(entry.getKey())).append('=').append(encode(entry.getValue()));
        }
        return out.toString();
    }

    /**
     * The application/x-www-form-urlencoded encoding of RFC 6749 appendix B, also used for each part of the Basic credentials: only
     * {@code A-Z a-z 0-9 - . _ ~} stay, a space is {@code +}, everything else is its UTF-8 bytes in percent-encoding with capital hex.
     */
    static String encode(String value) {
        StringBuilder out = new StringBuilder();
        for (byte b : value.getBytes(StandardCharsets.UTF_8)) {
            int c = b & 0xff;
            if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~') {
                out.append((char) c);
            } else if (c == ' ') {
                out.append('+');
            } else {
                out.append('%').append(Character.toUpperCase(Character.forDigit(c >> 4, 16))).append(Character.toUpperCase(Character.forDigit(c & 0xf, 16)));
            }
        }
        return out.toString();
    }

    // ---- HTTP ----

    /** An answer of 2xx. */
    private static final class Answer {
        final int status;
        final String body;

        Answer(int status, String body) {
            this.status = status;
            this.body = body;
        }
    }

    private Answer get(String target) {
        return send("GET", target, Collections.<String, String>emptyMap(), null);
    }

    private JsonNode object(Answer answer) {
        try {
            JsonNode json = MAPPER.readTree(answer.body);
            if (json != null && json.isObject()) {
                return json;
            }
        } catch (IOException notJson) {
            throw new TradersPostOAuthException(TradersPostOAuthException.BAD_RESPONSE, "the answer is not JSON", answer.status, null, null, null);
        }
        throw new TradersPostOAuthException(TradersPostOAuthException.BAD_RESPONSE, "the answer is not a JSON object", answer.status, null, null, null);
    }

    /** Sends the request without a bearer token, follows no redirect, and reads an answer of 2xx as text and any other as a {@link TradersPostOAuthException}. */
    private Answer send(String method, String target, Map<String, String> headers, String body) {
        URI uri = secureUri(target);
        if (uri == null) {
            // The address is not printed: it can carry a password.
            throw new TradersPostInvalidArgumentException("The address of an OAuth endpoint must be an https address with a host and without user information, spaces, control characters or backslashes (http only for localhost, 127.0.0.1 or [::1]).");
        }
        HttpRequest.Builder request = HttpRequest.newBuilder(uri)
            .timeout(timeout)
            .header("Accept", "application/json")
            .header("User-Agent", TradersPostClient.USER_AGENT)
            .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        headers.forEach(request::header);

        String host = uri.getHost();
        long deadline = System.nanoTime() + timeout.toNanos();
        HttpResponse<InputStream> response;
        try {
            response = http.send(request.build(), HttpResponse.BodyHandlers.ofInputStream());
        } catch (HttpTimeoutException timedOut) {
            throw new TradersPostTimeoutException("The OAuth request to " + host + " timed out.", timedOut);
        } catch (IOException failed) {
            throw new TradersPostConnectionException("The OAuth request to " + host + " failed: " + failed.getClass().getSimpleName(), failed);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new TradersPostConnectionException("The OAuth request to " + host + " was interrupted.", interrupted);
        }

        int status = response.statusCode();
        byte[] raw = read(response.body(), host, deadline, status);
        String text = new String(raw, StandardCharsets.UTF_8);
        if (status >= 300) {
            Duration retryAfter = RetryAfter.of(response.headers());
            String challenge = response.headers().allValues("WWW-Authenticate").isEmpty() ? null : String.join(", ", response.headers().allValues("WWW-Authenticate"));
            String code = null;
            String description = null;
            try {
                JsonNode json = MAPPER.readTree(text);
                if (json != null && json.isObject()) {
                    code = OAuthMetadata.text(json, "error");
                    description = OAuthMetadata.text(json, "error_description");
                }
            } catch (IOException notJson) {
                code = null;
            }
            if (code == null || code.isEmpty()) {
                code = TradersPostOAuthException.BAD_RESPONSE;
                description = host + " answered " + status + " with no OAuth error";
            }
            throw new TradersPostOAuthException(code, description, status, response.headers(), retryAfter, challenge);
        }
        return new Answer(status, text);
    }

    /**
     * The body, read on another thread so that an interrupt of the caller's ends the wait and keeps the flag: the response stream of
     * JDK 11 swallows one and goes on reading.
     */
    private static byte[] read(InputStream stream, String host, long deadline, int status) {
        FutureTask<byte[]> reading = new FutureTask<>(() -> drain(stream, host, deadline, status));
        READERS.execute(reading);
        try {
            return reading.get();
        } catch (InterruptedException interrupted) {
            try {
                stream.close();
            } catch (IOException ignored) {
                // The answer is being abandoned anyway.
            }
            Thread.currentThread().interrupt();
            throw new TradersPostConnectionException("The OAuth request to " + host + " was interrupted.", interrupted);
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof Error) {
                throw (Error) failed.getCause();
            }
            throw (RuntimeException) failed.getCause();
        }
    }

    /** Reads the body until the deadline of the request; a body of more than {@link #BODY_LIMIT} bytes is not an answer of an OAuth endpoint. */
    private static byte[] drain(InputStream stream, String host, long deadline, int status) {
        AtomicBoolean late = new AtomicBoolean();
        ScheduledFuture<?> guard = WATCHDOG.schedule(() -> {
            late.set(true);
            try {
                stream.close();
            } catch (IOException ignored) {
                // Closing is only to wake the reader.
            }
        }, Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            byte[] buffer = new byte[8192];
            while (out.size() <= BODY_LIMIT) {
                int n = stream.read(buffer, 0, Math.min(buffer.length, BODY_LIMIT + 1 - out.size()));
                if (n < 0) {
                    break;
                }
                out.write(buffer, 0, n);
            }
            if (late.get() && !whole(out)) {
                throw new TradersPostTimeoutException("The OAuth answer of " + host + " did not arrive in time.", null);
            }
            if (out.size() > BODY_LIMIT) {
                throw new TradersPostOAuthException(TradersPostOAuthException.BAD_RESPONSE, host + " answered with more than " + BODY_LIMIT + " bytes", status, null, null, null);
            }
            return out.toByteArray();
        } catch (IOException failed) {
            if (whole(out)) {
                return out.toByteArray();
            }
            if (late.get()) {
                throw new TradersPostTimeoutException("The OAuth answer of " + host + " did not arrive in time.", failed);
            }
            throw new TradersPostConnectionException("The OAuth answer of " + host + " could not be read: " + failed.getClass().getSimpleName(), failed);
        } finally {
            guard.cancel(false);
            try {
                stream.close();
            } catch (IOException ignored) {
                // Nothing more to read.
            }
        }
    }

    /** Whether all of an answer is there although its end did not come in time: it can hold the only copy of a new refresh token. */
    private static boolean whole(ByteArrayOutputStream read) {
        try {
            JsonNode json = MAPPER.readTree(read.toByteArray());
            return json != null && json.isObject();
        } catch (IOException cut) {
            return false;
        }
    }
}
