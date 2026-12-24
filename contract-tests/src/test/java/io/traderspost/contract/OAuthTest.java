package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.traderspost.AuthorizationRequest;
import io.traderspost.ClientAuthMethod;
import io.traderspost.ClientMetadataDocument;
import io.traderspost.OAuth;
import io.traderspost.OAuthMetadata;
import io.traderspost.ProtectedResourceMetadata;
import io.traderspost.RegisteredClient;
import io.traderspost.Scope;
import io.traderspost.TokenSet;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConfigurationException;
import io.traderspost.TradersPostConnectionException;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostInvalidArgumentException;
import io.traderspost.TradersPostOAuthException;
import io.traderspost.TradersPostTimeoutException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The OAuth helpers against a local server of their own: what is put on the wire, and what is made of what comes back. */
class OAuthTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String GOOD_TOKEN = "{\"access_token\":\"a1\",\"token_type\":\"Bearer\",\"expires_in\":3600,\"refresh_token\":\"r2\",\"scope\":\"read:account read:trading\"}";

    /** What the server was sent. */
    static final class Seen {
        String method;
        String path;
        Map<String, List<String>> headers;
        String body;

        Map<String, String> form() throws Exception {
            Map<String, String> form = new LinkedHashMap<>();
            if (body.isEmpty()) {
                return form;
            }
            for (String pair : body.split("&")) {
                int equals = pair.indexOf('=');
                form.put(URLDecoder.decode(pair.substring(0, equals), "UTF-8"), URLDecoder.decode(pair.substring(equals + 1), "UTF-8"));
            }
            return form;
        }

        String header(String name) {
            for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
                if (entry.getKey().equalsIgnoreCase(name)) {
                    return entry.getValue().get(0);
                }
            }
            return null;
        }
    }

    private HttpServer server;
    private final List<Seen> seen = new CopyOnWriteArrayList<>();
    private int status = 200;
    private String reply = GOOD_TOKEN;
    private final Map<String, String> replyHeaders = new LinkedHashMap<>();
    private String base;
    private JsonNode vectors;

    @BeforeEach
    void setUp() throws Exception {
        try (InputStream stream = OAuthTest.class.getResourceAsStream("/oauth-vectors.json")) {
            vectors = MAPPER.readTree(stream);
        }
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            Seen request = new Seen();
            request.method = exchange.getRequestMethod();
            request.path = exchange.getRequestURI().getPath();
            request.headers = exchange.getRequestHeaders();
            request.body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            seen.add(request);
            byte[] payload = reply.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            replyHeaders.forEach((name, value) -> exchange.getResponseHeaders().set(name, value));
            exchange.sendResponseHeaders(status, payload.length == 0 ? -1 : payload.length);
            if (payload.length > 0) {
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(payload);
                }
            }
            exchange.close();
        });
        server.start();
        base = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void tearDown() {
        server.stop(0);
    }

    private OAuth.Builder oauth() {
        return OAuth.builder().baseUrl(base);
    }

    private Seen last() {
        return seen.get(seen.size() - 1);
    }

    private String verifier() {
        return vectors.get("pkce").get("verifier").asText();
    }

    private static List<String> names(JsonNode array) {
        List<String> names = new ArrayList<>();
        array.forEach(node -> names.add(node.asText()));
        return names;
    }

    private static List<String> values(List<Scope> scopes) {
        return scopes.stream().map(Scope::getValue).collect(Collectors.toList());
    }

    private static Map<String, String> query(String url) throws Exception {
        Map<String, String> query = new LinkedHashMap<>();
        for (String pair : URI.create(url).getRawQuery().split("&")) {
            int equals = pair.indexOf('=');
            query.put(URLDecoder.decode(pair.substring(0, equals), "UTF-8"), URLDecoder.decode(pair.substring(equals + 1), "UTF-8"));
        }
        return query;
    }

    @Test
    void aWholeTokenAnswerIsKeptThoughItsEndCameTooLate() {
        for (boolean failsWhenClosed : new boolean[] {false, true}) {
            FakeHttpClient http = new FakeHttpClient().unendedBody(200, GOOD_TOKEN, failsWhenClosed);
            OAuth oauth = oauth().clientId("app-1").httpClient(http).timeout(Duration.ofMillis(100)).build();

            assertEquals("r2", oauth.refresh("r1").getRefreshToken());
        }
        FakeHttpClient cut = new FakeHttpClient().unendedBody(200, GOOD_TOKEN.substring(0, 40), false);
        OAuth oauth = oauth().clientId("app-1").httpClient(cut).timeout(Duration.ofMillis(100)).build();

        assertThrows(TradersPostTimeoutException.class, () -> oauth.refresh("r1"));
    }

    @Test
    void theCodeChallengeIsTheOneOfTheRfc7636Example() {
        assertEquals(vectors.get("pkce").get("challenge").asText(), OAuth.codeChallenge(verifier()));
    }

    @Test
    void aCodeVerifierIsRandomAndAllowedByTheStandard() {
        String first = OAuth.newCodeVerifier();
        assertTrue(first.matches("^[A-Za-z0-9\\-._~]{43}$"), first);
        assertNotEquals(first, OAuth.newCodeVerifier());
    }

    @Test
    void theScopesAndTheDefaultsAreTheOnesOfTheApi() {
        assertEquals(names(vectors.get("scopes")), Arrays.stream(Scope.values()).map(Scope::getValue).collect(Collectors.toList()));
        assertEquals(names(vectors.get("defaultScopes")), values(Scope.defaults()));
        assertFalse(Scope.defaults().contains(Scope.WRITE_TRADING_LIVE));
        assertEquals(Scope.READ_ACCOUNT, Scope.fromValue("read:account").get());
        assertFalse(Scope.fromValue("read:everything").isPresent());
    }

    @Test
    void anAuthorizationRequestCarriesPkceAndAState() throws Exception {
        OAuth oauth = OAuth.builder().clientId("app-1").build();
        AuthorizationRequest request = oauth.newAuthorizationRequest("https://app.example/cb", Arrays.asList(Scope.READ_ACCOUNT, Scope.WRITE_TRADING_LIVE), null, "https://api.traderspost.io/");
        assertTrue(request.getUrl().startsWith(OAuth.DEFAULT_AUTHORIZATION_URL + "?"), request.getUrl());
        Map<String, String> query = query(request.getUrl());
        assertEquals("code", query.get("response_type"));
        assertEquals("app-1", query.get("client_id"));
        assertEquals("https://app.example/cb", query.get("redirect_uri"));
        assertEquals("read:account write:trading:live", query.get("scope"));
        assertEquals(request.getState(), query.get("state"));
        assertEquals(OAuth.codeChallenge(request.getCodeVerifier()), query.get("code_challenge"));
        assertEquals("S256", query.get("code_challenge_method"));
        assertEquals("https://api.traderspost.io/", query.get("resource"));
        assertTrue(Base64.getUrlDecoder().decode(request.getState()).length >= 24);
        assertTrue(request.getCodeVerifier().matches("^[A-Za-z0-9\\-._~]{43}$"));
        assertFalse(request.toString().contains(request.getCodeVerifier()));
        assertNotEquals(request.getState(), oauth.newAuthorizationRequest("https://app.example/cb", Scope.defaults()).getState());
    }

    @Test
    void anAuthorizationRequestWithoutScopesLeavesThemOutSoTheServerAsksForTheReadOnes() throws Exception {
        OAuth oauth = OAuth.builder().clientId("app-1").build();
        Map<String, String> query = query(oauth.newAuthorizationRequest("https://app.example/cb", null, "mine", null).getUrl());
        assertFalse(query.containsKey("scope"));
        assertEquals("mine", query.get("state"));
        assertFalse(query.containsKey("resource"));
    }

    @Test
    void anAuthorizationRequestForAnotherServerNeedsItsSignInPage() {
        OAuth other = OAuth.builder().clientId("app-1").baseUrl("http://127.0.0.1:9").build();
        assertThrows(TradersPostInvalidArgumentException.class, () -> other.newAuthorizationRequest("https://app.example/cb", Scope.defaults()));
        OAuth named = OAuth.builder().clientId("app-1").baseUrl("http://127.0.0.1:9").authorizationEndpoint("http://127.0.0.1:9/oauth/authorize").build();
        assertTrue(named.newAuthorizationRequest("https://app.example/cb", Scope.defaults()).getUrl().startsWith("http://127.0.0.1:9/oauth/authorize?"));
    }

    @Test
    void anAuthorizationRequestNeedsAClientIdAndARedirectUri() {
        List<Scope> scopes = Scope.defaults();
        assertThrows(TradersPostInvalidArgumentException.class, () -> OAuth.builder().build().newAuthorizationRequest("https://app.example/cb", scopes));
        assertThrows(TradersPostInvalidArgumentException.class, () -> OAuth.builder().clientId("").build().newAuthorizationRequest("https://app.example/cb", scopes));
        assertThrows(TradersPostInvalidArgumentException.class, () -> OAuth.builder().clientId("a").build().newAuthorizationRequest("", scopes));
        assertThrows(TradersPostInvalidArgumentException.class, () -> OAuth.builder().clientId("a").build().newAuthorizationRequest(null, scopes));
    }

    @Test
    void thereIsNoOverloadThatAddsTheDefaultScopesBehindYourBack() {
        for (java.lang.reflect.Method method : OAuth.class.getMethods()) {
            if (method.getName().equals("newAuthorizationRequest")) {
                assertTrue(method.getParameterCount() >= 2, "newAuthorizationRequest(redirectUri) hides the choice of scopes: " + method);
            }
        }
    }

    @Test
    void theRedirectIsReadAsTheVectorsSay() {
        JsonNode callbacks = vectors.get("callbacks");
        String state = callbacks.get("state").asText();
        String issuer = callbacks.get("issuer").asText();
        Map<String, String> failures = new LinkedHashMap<>();
        failures.put("state", TradersPostOAuthException.STATE_MISMATCH);
        failures.put("issuer", TradersPostOAuthException.ISSUER_MISMATCH);
        failures.put("code", TradersPostOAuthException.MISSING_CODE);
        for (JsonNode c : callbacks.get("cases")) {
            String name = c.get("name").asText();
            String url = c.get("url").asText();
            if (c.has("code")) {
                assertEquals(c.get("code").asText(), OAuth.parseCallback(url, state, issuer), name);
            } else {
                TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> OAuth.parseCallback(url, state, issuer), name);
                if (c.has("error")) {
                    assertEquals(c.get("error").asText(), refusal.getCode(), name);
                    if (c.has("description")) {
                        assertEquals(c.get("description").asText(), refusal.getDescription(), name);
                    }
                } else {
                    assertEquals(failures.get(c.get("failure").asText()), refusal.getCode(), name);
                }
                assertEquals(0, refusal.getStatus(), name);
            }
        }
    }

    @Test
    void aCallbackNeedsTheStateAndTheIssuerToCompareWith() {
        assertThrows(TradersPostInvalidArgumentException.class, () -> OAuth.parseCallback("https://a.example/cb?code=x", "", "https://api.example"));
        assertThrows(TradersPostInvalidArgumentException.class, () -> OAuth.parseCallback("https://a.example/cb?code=x&state=s", "s", ""));
        assertThrows(TradersPostInvalidArgumentException.class, () -> OAuth.parseCallback("https://a.example/cb?code=x y", "s", "i"));
    }

    @Test
    void aRefusalSurvivesABadPercentEscapeAndANonAsciiCharacter() {
        for (String url : new String[] {
            "https://a.example/cb?error=access_denied&error_description=%zz&state=s&iss=i",
            "https://a.example/cb?error=access_denied&error_description=%&state=s&iss=i",
            "https://a.example/cb?error=access_denied&error_description=caf\u00e9&state=s&iss=i",
            "https://a.example/cb?error=access_denied&error_description=%E0%A4%A&state=s&iss=i",
            "https://a.example/cb?state=s&iss=i&error=access_denied&error_description=%zz#frag",
            "com.example.app:/cb?error=access_denied&error_description=%zz&state=s&iss=i"}) {
            TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> OAuth.parseCallback(url, "s", "i"), url);
            assertEquals("access_denied", refusal.getCode(), url);
        }
        TradersPostOAuthException described = assertThrows(TradersPostOAuthException.class, () -> OAuth.parseCallback("https://a.example/cb?error=access_denied&error_description=No%20thanks+%zz&state=s&iss=i", "s", "i"));
        assertEquals("No thanks %zz", described.getDescription());
        assertEquals("c\u00f3de", OAuth.parseCallback("https://a.example/cb?code=c%C3%B3de&state=s&iss=i", "s", "i"));
        assertEquals("a%zzb", OAuth.parseCallback("https://a.example/cb?code=a%zzb&state=s&iss=i", "s", "i"));
        // A repeated error stays the first value.
        assertEquals("access_denied", assertThrows(TradersPostOAuthException.class, () -> OAuth.parseCallback("https://a.example/cb?error=access_denied&error=other&state=s&iss=i", "s", "i")).getCode());
    }

    @Test
    void anOpaqueCustomSchemeRedirectIsParsed() {
        assertEquals("abc", OAuth.parseCallback("com.example.app:oauth2?code=abc&state=s&iss=i", "s", "i"));
        assertEquals("abc", OAuth.parseCallback("com.example.app:/oauth2?code=abc&state=s&iss=i", "s", "i"));
        assertEquals("abc", OAuth.parseCallback("com.example.app://cb?code=abc&state=s&iss=i", "s", "i"));
        assertEquals(TradersPostOAuthException.STATE_MISMATCH, assertThrows(TradersPostOAuthException.class, () -> OAuth.parseCallback("com.example.app:oauth2?code=abc&state=x&iss=i", "s", "i")).getCode());
    }

    @Test
    void aRepeatedStateIssuerOrCodeIsRefused() {
        assertEquals(TradersPostOAuthException.STATE_MISMATCH, assertThrows(TradersPostOAuthException.class, () -> OAuth.parseCallback("https://a.example/cb?code=c&state=s&state=s&iss=i", "s", "i")).getCode());
        assertEquals(TradersPostOAuthException.ISSUER_MISMATCH, assertThrows(TradersPostOAuthException.class, () -> OAuth.parseCallback("https://a.example/cb?code=c&state=s&iss=i&iss=i", "s", "i")).getCode());
        assertEquals(TradersPostOAuthException.MISSING_CODE, assertThrows(TradersPostOAuthException.class, () -> OAuth.parseCallback("https://a.example/cb?code=c&code=c&state=s&iss=i", "s", "i")).getCode());
    }

    @Test
    void aCallbackThatIsNotAnAbsoluteAddressIsAnInvalidArgumentNotAStateMismatch() {
        for (String bad : new String[] {"", "/cb?code=x&state=s&iss=i", "cb?code=x&state=s&iss=i", "?code=x&state=s&iss=i"}) {
            assertThrows(TradersPostInvalidArgumentException.class, () -> OAuth.parseCallback(bad, "s", "i"), bad);
        }
        assertThrows(TradersPostInvalidArgumentException.class, () -> OAuth.parseCallback(null, "s", "i"));
    }

    @Test
    void aPublicAppExchangesTheCodeWithItsClientIdAndTheVerifierAndNoSecret() throws Exception {
        TokenSet set;
        Instant before = Instant.now();
        set = oauth().clientId("app-1").build().exchange("c1", "https://app.example/cb", verifier(), "https://api.traderspost.io/");
        Seen request = last();
        Map<String, String> form = request.form();
        assertEquals("authorization_code", form.get("grant_type"));
        assertEquals("c1", form.get("code"));
        assertEquals("https://app.example/cb", form.get("redirect_uri"));
        assertEquals(verifier(), form.get("code_verifier"));
        assertEquals("app-1", form.get("client_id"));
        assertEquals("https://api.traderspost.io/", form.get("resource"));
        assertFalse(form.containsKey("client_secret"));
        assertNull(request.header("Authorization"));
        assertEquals("POST", request.method);
        assertEquals("/oauth/token", request.path);
        assertEquals("application/x-www-form-urlencoded", request.header("Content-Type"));
        assertEquals("application/json", request.header("Accept"));
        assertEquals(TradersPostClient.USER_AGENT, request.header("User-Agent"));
        assertTrue(request.header("User-Agent").startsWith("traderspost-java/"));

        assertEquals("a1", set.getAccessToken());
        assertEquals("Bearer", set.getTokenType());
        assertEquals("r2", set.getRefreshToken());
        assertEquals(Arrays.asList("read:account", "read:trading"), set.getScopes());
        assertTrue(set.hasScope(Scope.READ_TRADING));
        assertFalse(set.getExpiresAt().get().isBefore(before.plus(Duration.ofMinutes(59))));
        assertFalse(set.expired(Duration.ZERO));
        assertTrue(set.expired(Duration.ofHours(2)));
    }

    @Test
    void aConfidentialAppSendsItsSecretInTheBodyOrAsBasicNeverBoth() throws Exception {
        oauth().clientId("app 1").clientSecret("s:3cret").build().exchange("c", "https://a/cb", verifier());
        Map<String, String> form = last().form();
        assertEquals("s:3cret", form.get("client_secret"));
        assertEquals("app 1", form.get("client_id"));
        assertNull(last().header("Authorization"));

        oauth().clientId("app 1").clientSecret("s:3cret").clientAuth(ClientAuthMethod.CLIENT_SECRET_BASIC).build().exchange("c", "https://a/cb", verifier());
        String header = last().header("Authorization");
        assertTrue(header.startsWith("Basic "), header);
        assertEquals("app+1:s%3A3cret", new String(Base64.getDecoder().decode(header.substring(6)), StandardCharsets.UTF_8));
        form = last().form();
        assertFalse(form.containsKey("client_secret"));
        assertFalse(form.containsKey("client_id"));
    }

    @Test
    void theBasicHeaderIsTheOneOfTheVector() throws Exception {
        JsonNode basic = vectors.get("basic");
        oauth().clientId(basic.get("clientId").asText()).clientSecret(basic.get("clientSecret").asText()).clientAuth(ClientAuthMethod.CLIENT_SECRET_BASIC).build().refresh("r");
        assertEquals(basic.get("authorization").asText(), last().header("Authorization"));
        assertEquals("Basic " + Base64.getEncoder().encodeToString(basic.get("encoded").asText().getBytes(StandardCharsets.UTF_8)), last().header("Authorization"));
    }

    @Test
    void aRefreshKeepsTheOldRefreshTokenWhenTheAnswerHasNoNewOneAndCanAskForFewerScopes() throws Exception {
        reply = "{\"access_token\":\"a9\",\"token_type\":\"Bearer\",\"expires_in\":60,\"scope\":\"read:account\"}";
        TokenSet set = oauth().clientId("app-1").build().refresh("r1", Collections.singletonList(Scope.READ_ACCOUNT), null);
        Map<String, String> form = last().form();
        assertEquals("refresh_token", form.get("grant_type"));
        assertEquals("r1", form.get("refresh_token"));
        assertEquals("read:account", form.get("scope"));
        assertEquals("app-1", form.get("client_id"));
        assertEquals("a9", set.getAccessToken());
        assertEquals("r1", set.getRefreshToken());
    }

    @Test
    void anErrorOfTheTokenEndpointIsAnOAuthErrorWithTheStatusTheChallengeAndTheWait() {
        status = 429;
        reply = "{\"error\":\"temporarily_unavailable\",\"error_description\":\"Too many requests.\"}";
        replyHeaders.put("Retry-After", "7");
        replyHeaders.put("WWW-Authenticate", "Basic realm=\"oauth\"");
        TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> oauth().clientId("app-1").build().refresh("r1"));
        assertEquals("temporarily_unavailable", refusal.getCode());
        assertEquals(429, refusal.getStatus());
        assertEquals(Duration.ofSeconds(7), refusal.getRetryAfter().get());
        assertEquals("Basic realm=\"oauth\"", refusal.getChallenge());
        assertEquals("Too many requests.", refusal.getDescription());
        assertTrue(refusal.getMessage().contains("temporarily_unavailable"));
        assertFalse(refusal.getMessage().contains("r1"));
    }

    private Duration waitOf(String retryAfter) {
        status = 429;
        reply = "{\"error\":\"temporarily_unavailable\"}";
        replyHeaders.clear();
        replyHeaders.put("Retry-After", retryAfter);
        TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> oauth().clientId("app-1").build().refresh("r1"));
        return refusal.getRetryAfter().orElse(null);
    }

    @Test
    void aRetryAfterIsReadAsSecondsOrAsADateAndIsNeverHostile() {
        assertEquals(Duration.ofSeconds(7), waitOf("7"));
        Duration dated = waitOf(java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME.format(java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC).plusSeconds(120)));
        assertTrue(dated.getSeconds() > 100 && dated.getSeconds() <= 120, dated.toString());
        assertEquals(Duration.ZERO, waitOf("Wed, 21 Oct 2015 07:28:00 GMT"));
        long ceiling = 315360000L;
        assertEquals(Duration.ofSeconds(ceiling), waitOf("9223372036854775807"));
        assertEquals(Duration.ofSeconds(ceiling), waitOf("1" + "0".repeat(30)));
        assertEquals(Duration.ofSeconds(ceiling), waitOf("Fri, 31 Dec 9999 23:59:59 GMT"));
        assertNull(waitOf("-5"));
        assertNull(waitOf("NaN"));
        assertNull(waitOf("soon"));
    }

    @Test
    void anOAuthErrorIsRetryableExactlyForA429() {
        for (int code : new int[] {400, 401, 500, 503}) {
            status = code;
            reply = "{\"error\":\"temporarily_unavailable\"}";
            TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> oauth().clientId("app-1").build().refresh("r1"));
            assertFalse(refusal.isRetryable(), "status " + code);
        }
        status = 429;
        assertTrue(assertThrows(TradersPostOAuthException.class, () -> oauth().clientId("app-1").build().refresh("r1")).isRetryable());
        assertFalse(assertThrows(TradersPostOAuthException.class, () -> OAuth.parseCallback("https://a.example/cb?code=x&state=other&iss=i", "s", "i")).isRetryable());
    }

    @Test
    void aBadResponseIsABadResponseWhateverIsWrongWithTheAnswer() {
        String huge = "{\"access_token\":\"a\",\"pad\":\"" + "x".repeat(1 << 20) + "\"}";
        String[][] cases = {
            {"500", "<html>Bad gateway</html>"},
            {"200", "not json"},
            {"200", "[]"},
            {"200", "{\"token_type\":\"Bearer\"}"},
            {"200", "{\"access_token\":\"\",\"token_type\":\"Bearer\"}"},
            {"200", huge},
            {"400", huge},
            {"200", "{\"access_token\":\"a\",\"token_type\":\"mac\"}"},
        };
        for (String[] c : cases) {
            status = Integer.parseInt(c[0]);
            reply = c[1];
            String label = c[0] + " " + c[1].substring(0, Math.min(40, c[1].length()));
            TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> oauth().clientId("app-1").build().refresh("r1"), label);
            assertEquals(TradersPostOAuthException.BAD_RESPONSE, refusal.getCode(), label);
            assertEquals(Integer.parseInt(c[0]), refusal.getStatus(), label);
        }
    }

    @Test
    void aSecondaryFieldOfTheWrongTypeNeverLosesTheTokens() {
        reply = "{\"access_token\":\"a1\",\"token_type\":null,\"expires_in\":\"3600\",\"scope\":null,\"refresh_token\":42}";
        TokenSet set = oauth().clientId("app-1").build().refresh("r1");
        assertEquals("a1", set.getAccessToken());
        assertEquals("Bearer", set.getTokenType());
        assertEquals("r1", set.getRefreshToken());
        assertTrue(set.getScopes().isEmpty());
        assertTrue(set.getExpiresAt().isPresent());
        assertTrue(set.expired(Duration.ofHours(2)));
        assertFalse(set.expired(Duration.ofMinutes(5)));

        reply = "{\"access_token\":\"a1\",\"token_type\":\"bearer\",\"expires_in\":1800.5,\"scope\":[\"read:account\"]}";
        TokenSet fractional = oauth().clientId("app-1").build().refresh("r1");
        assertTrue(fractional.expired(Duration.ofMinutes(31)));
        assertFalse(fractional.expired(Duration.ofMinutes(29)));
        assertTrue(fractional.getScopes().isEmpty());
        assertEquals("bearer", fractional.getTokenType());

        reply = "{\"access_token\":\"a1\",\"token_type\":\"\"}";
        assertEquals("Bearer", oauth().clientId("app-1").build().refresh("r1").getTokenType());

        reply = "{\"access_token\":\"a1\"}";
        assertEquals("a1", oauth().clientId("app-1").build().refresh("r1").getAccessToken());
    }

    @Test
    void aHostileExpiresInIsClampedOrMeansNoExpiry() {
        Instant ceiling = Instant.now().plusSeconds(315360000L + 60);
        for (String hostile : new String[] {"1e30", "1000000000000000000000000000000", "9223372036854775807", "\"1e30\""}) {
            reply = "{\"access_token\":\"a1\",\"token_type\":\"Bearer\",\"expires_in\":" + hostile + "}";
            TokenSet set = oauth().clientId("app-1").build().refresh("r1");
            assertTrue(set.getExpiresAt().isPresent(), hostile);
            assertFalse(set.getExpiresAt().get().isAfter(ceiling), hostile);
            assertTrue(set.getExpiresAt().get().isAfter(Instant.now().plusSeconds(315360000L - 60)), hostile);
        }
        for (String none : new String[] {"\"NaN\"", "\"Infinity\"", "\"soon\"", "null", "true", "[]"}) {
            reply = "{\"access_token\":\"a1\",\"token_type\":\"Bearer\",\"expires_in\":" + none + "}";
            assertFalse(oauth().clientId("app-1").build().refresh("r1").getExpiresAt().isPresent(), none);
        }
    }

    @Test
    void aLifetimeOfZeroOrLessIsAnExpiredTokenNotOneThatNeverExpires() {
        for (String given : new String[] {"0", "-1", "-1e30", "0.0", "\"0\"", "\"-5\""}) {
            reply = "{\"access_token\":\"a1\",\"token_type\":\"Bearer\",\"expires_in\":" + given + "}";
            TokenSet set = oauth().clientId("app-1").build().refresh("r1");
            assertTrue(set.getExpiresAt().isPresent(), given);
            assertFalse(set.getExpiresAt().get().isAfter(Instant.now()), given);
            assertTrue(set.expired(Duration.ZERO), given);
        }
    }

    @Test
    void anAnswerWithJunkAfterTheJsonIsABadResponse() {
        for (String junk : new String[] {GOOD_TOKEN + " junk", GOOD_TOKEN + "{}", GOOD_TOKEN + "]"}) {
            reply = junk;
            TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> oauth().clientId("app-1").build().refresh("r1"), junk);
            assertEquals(TradersPostOAuthException.BAD_RESPONSE, refusal.getCode(), junk);
        }
        reply = "{\"resource\":\"x\"} junk";
        TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> oauth().build().protectedResource());
        assertEquals(TradersPostOAuthException.BAD_RESPONSE, refusal.getCode());
        reply = GOOD_TOKEN + "  \n";
        assertEquals("a1", oauth().clientId("app-1").build().refresh("r1").getAccessToken());
    }

    @Test
    void anAnswerThatIsNotOAuthIsABadResponseAndNoRedirectIsFollowed() throws Exception {
        status = 307;
        reply = "";
        replyHeaders.put("Location", base + "/elsewhere");
        TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> oauth().clientId("app-1").build().refresh("r1"));
        assertEquals(TradersPostOAuthException.BAD_RESPONSE, refusal.getCode());
        assertEquals(307, refusal.getStatus());
        assertEquals(1, seen.size(), "the redirect was followed, with the secret");

        status = 200;
        reply = "<html>";
        replyHeaders.clear();
        TradersPostOAuthException notJson = assertThrows(TradersPostOAuthException.class, () -> oauth().clientId("app-1").build().refresh("r1"));
        assertEquals(TradersPostOAuthException.BAD_RESPONSE, notJson.getCode());
        reply = "{\"token_type\":\"Bearer\"}";
        assertEquals(TradersPostOAuthException.BAD_RESPONSE, assertThrows(TradersPostOAuthException.class, () -> oauth().clientId("app-1").build().refresh("r1")).getCode());
        status = 500;
        reply = "oops";
        TradersPostOAuthException server = assertThrows(TradersPostOAuthException.class, () -> oauth().clientId("app-1").build().refresh("r1"));
        assertEquals(TradersPostOAuthException.BAD_RESPONSE, server.getCode());
        assertEquals(500, server.getStatus());
    }

    @Test
    void anHttpClientThatFollowsRedirectsIsRefused() {
        HttpClient following = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL).build();
        assertThrows(TradersPostConfigurationException.class, () -> oauth().clientId("a").httpClient(following).build());
        HttpClient never = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();
        oauth().clientId("a").httpClient(never).build();
    }

    @Test
    void aConnectionFailureIsTheClientsErrorNotAnOAuthError() {
        OAuth oauth = OAuth.builder().clientId("app-1").baseUrl("http://127.0.0.1:1").build();
        TradersPostException failure = assertThrows(TradersPostConnectionException.class, oauth::discover);
        assertFalse(failure instanceof TradersPostOAuthException);
    }

    @Test
    void aBodyThatNeverEndsIsATimeout() throws Exception {
        HttpServer slow = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        CountDownLatch finished = new CountDownLatch(1);
        slow.createContext("/", exchange -> {
            exchange.sendResponseHeaders(200, 0);
            OutputStream out = exchange.getResponseBody();
            out.write('{');
            out.flush();
            try {
                finished.await();
            } catch (InterruptedException stop) {
                Thread.currentThread().interrupt();
            }
            exchange.close();
        });
        slow.start();
        try {
            OAuth oauth = OAuth.builder().clientId("a").baseUrl("http://127.0.0.1:" + slow.getAddress().getPort()).timeout(Duration.ofMillis(300)).build();
            assertThrows(TradersPostTimeoutException.class, oauth::discover);
        } finally {
            finished.countDown();
            slow.stop(0);
        }
    }

    @Test
    void aServerThatNeverAnswersIsATimeoutNotAnOAuthError() throws Exception {
        HttpServer silent = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        CountDownLatch finished = new CountDownLatch(1);
        silent.createContext("/", exchange -> {
            try {
                finished.await();
            } catch (InterruptedException stop) {
                Thread.currentThread().interrupt();
            }
            exchange.close();
        });
        silent.start();
        try {
            OAuth oauth = OAuth.builder().clientId("a").baseUrl("http://127.0.0.1:" + silent.getAddress().getPort()).timeout(Duration.ofMillis(300)).build();
            TradersPostException failure = assertThrows(TradersPostTimeoutException.class, () -> oauth.refresh("r"));
            assertFalse(failure instanceof TradersPostOAuthException);
        } finally {
            finished.countDown();
            silent.stop(0);
        }
    }

    @Test
    void theArgumentsOfAnExchangeAndARefreshAreCheckedBeforeAnythingIsSent() {
        OAuth oauth = oauth().clientId("app-1").build();
        assertThrows(TradersPostInvalidArgumentException.class, () -> oauth.exchange("", "https://a/cb", verifier()));
        assertThrows(TradersPostInvalidArgumentException.class, () -> oauth.exchange("c", "https://a/cb", "short"));
        assertThrows(TradersPostInvalidArgumentException.class, () -> oauth.exchange("c", "https://a/cb", null));
        assertThrows(TradersPostInvalidArgumentException.class, () -> oauth.refresh(""));
        assertTrue(seen.isEmpty());
    }

    @Test
    void theConfigurationIsCheckedWhenTheHelpersAreMade() {
        assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().baseUrl("api.example").build());
        assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().clientId("a").clientAuth(ClientAuthMethod.CLIENT_SECRET_BASIC).build());
        assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().clientId("a").clientAuth(ClientAuthMethod.CLIENT_SECRET_POST).build());
        assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().timeout(Duration.ZERO).build());
        assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().timeout(Duration.ofSeconds(-1)).build());
        assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().timeout(null).build());
    }

    @Test
    void aHugeTimeoutIsCutToOneHourNotAnOverflow() {
        for (Duration huge : new Duration[] {Duration.ofHours(2), Duration.ofDays(365 * 1000L), Duration.ofSeconds(Long.MAX_VALUE), Duration.ofSeconds(Long.MAX_VALUE, 999_999_999)}) {
            OAuth oauth = oauth().clientId("app-1").timeout(huge).build();
            assertEquals("a1", oauth.refresh("r1").getAccessToken(), huge.toString());
        }
    }

    @Test
    void aHugeMarginNeverOverflowsExpired() {
        TokenSet set = new TokenSet("a", "Bearer", "r", null, Instant.now().plusSeconds(3600));
        assertTrue(set.expired(Duration.ofSeconds(Long.MAX_VALUE, 999_999_999)));
        assertFalse(set.expired(Duration.ofSeconds(Long.MIN_VALUE)));
        assertFalse(new TokenSet("a", "Bearer", "r", null, null).expired(Duration.ofSeconds(Long.MAX_VALUE)));
        assertTrue(new TokenSet("a", "Bearer", "r", null, Instant.MIN).expired(Duration.ZERO));
        assertTrue(new TokenSet("a", "Bearer", "r", null, Instant.MAX).expired(Duration.ofSeconds(Long.MAX_VALUE)));
    }

    @Test
    void everyAddressIsHttpsExceptOnTheMachineYouAreOn() {
        for (String refused : new String[] {"http://api.example", "http://10.0.0.1", "http://localhost.example.com", "http://127.0.0.2", "http://app.localhost", "http://app.localhost:3000", "ftp://api.example", "https:///x"}) {
            assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().baseUrl(refused).build(), refused);
            assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().authorizationEndpoint(refused).build(), refused);
            assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().tokenEndpoint(refused).build(), refused);
            assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().registrationEndpoint(refused).build(), refused);
        }
        for (String allowed : new String[] {"https://api.example", "http://localhost", "http://localhost:8080", "http://LOCALHOST", "http://127.0.0.1:9", "http://[::1]:9"}) {
            OAuth.builder().baseUrl(allowed).authorizationEndpoint(allowed + "/a").tokenEndpoint(allowed + "/t").registrationEndpoint(allowed + "/r").build();
        }
        assertTrue(seen.isEmpty());
    }

    @Test
    void anAddressWithUserInformationOrControlCharactersIsRefusedAndNeverPrinted() {
        String[] refused = {"https://user:pw-secret@api.example", "https://pw-secret@api.example/x", "http://user:pw-secret@localhost:8080", "https://api.example\\@localhost", "http://evil.example\\@localhost/oauth/token",
            "https://api.example/\u0000", "https://api.example/ x", "https://api.example/\n", "https://api.example/\u007f", "https://api.example/a\tb"};
        for (String address : refused) {
            for (java.util.function.Function<String, OAuth.Builder> setting : Arrays.<java.util.function.Function<String, OAuth.Builder>>asList(
                a -> OAuth.builder().baseUrl(a), a -> OAuth.builder().authorizationEndpoint(a), a -> OAuth.builder().tokenEndpoint(a), a -> OAuth.builder().registrationEndpoint(a))) {
                TradersPostConfigurationException failure = assertThrows(TradersPostConfigurationException.class, () -> setting.apply(address).build(), address);
                assertPrintsNoPassword(failure);
            }
            TradersPostInvalidArgumentException argument = assertThrows(TradersPostInvalidArgumentException.class, () -> oauth().build().protectedResourceAt(address), address);
            assertPrintsNoPassword(argument);
        }
        TradersPostConfigurationException hostOnly = assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().baseUrl("http://user:pw-secret@api.example:8443").build());
        assertTrue(hostOnly.getMessage().contains("api.example:8443"), hostOnly.getMessage());
        reply = "{\"issuer\":\"" + base + "\",\"token_endpoint\":\"https://user:pw-secret@api.example/oauth/token\"}";
        OAuthMetadata withSecret = oauth().build().discover();
        assertPrintsNoPassword(assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().withMetadata(withSecret)));
        assertTrue(seen.size() == 1);
    }

    private static void assertPrintsNoPassword(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            assertFalse(String.valueOf(cause.getMessage()).contains("pw-secret") || cause.toString().contains("pw-secret"), cause.toString());
        }
    }

    @Test
    void anEndpointOfTheServersOwnDescriptionIsHttpsToo() {
        reply = "{\"issuer\":\"" + base + "\",\"authorization_endpoint\":\"http://evil.example/authorize\",\"token_endpoint\":\"https://api.example/oauth/token\"}";
        OAuthMetadata plain = oauth().build().discover();
        assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().withMetadata(plain));
        reply = "{\"issuer\":\"" + base + "\",\"authorization_endpoint\":\"https://api.example/authorize\",\"token_endpoint\":\"http://evil.example/oauth/token\"}";
        OAuthMetadata tokens = oauth().build().discover();
        assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().withMetadata(tokens));
        reply = "{\"issuer\":\"" + base + "\",\"registration_endpoint\":\"http://evil.example/register\"}";
        OAuthMetadata registration = oauth().build().discover();
        assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().withMetadata(registration));
        reply = "{\"issuer\":\"" + base + "\",\"authorization_endpoint\":\"https://api.example/authorize\",\"token_endpoint\":\"http://127.0.0.1:9/oauth/token\"}";
        OAuth.builder().withMetadata(oauth().build().discover()).build();
        assertThrows(TradersPostInvalidArgumentException.class, () -> oauth().build().protectedResourceAt("http://evil.example/.well-known/oauth-protected-resource"));
    }

    @Test
    void discoveryChecksTheIssuerAgainstTheAddressItWasReadFrom() {
        reply = "{\"issuer\":\"https://other.example\",\"token_endpoint\":\"https://other.example/oauth/token\"}";
        assertEquals(TradersPostOAuthException.BAD_RESPONSE, assertThrows(TradersPostOAuthException.class, () -> oauth().build().discover()).getCode());
        reply = "{\"token_endpoint\":\"" + base + "/oauth/token\"}";
        assertEquals(TradersPostOAuthException.BAD_RESPONSE, assertThrows(TradersPostOAuthException.class, () -> oauth().build().discover()).getCode());
        reply = "{\"issuer\":\"\"}";
        assertEquals(TradersPostOAuthException.BAD_RESPONSE, assertThrows(TradersPostOAuthException.class, () -> oauth().build().discover()).getCode());
        reply = "{\"issuer\":5}";
        assertEquals(TradersPostOAuthException.BAD_RESPONSE, assertThrows(TradersPostOAuthException.class, () -> oauth().build().discover()).getCode());
        // The issuer is the address it was read from, character for character: a trailing slash on the issuer is a difference.
        reply = "{\"issuer\":\"" + base + "/\"}";
        TradersPostOAuthException slash = assertThrows(TradersPostOAuthException.class, () -> oauth().build().discover());
        assertEquals(TradersPostOAuthException.BAD_RESPONSE, slash.getCode());
        assertTrue(slash.getDescription().contains("trailing slash"), slash.getDescription());
        reply = "{\"issuer\":\"" + base.toUpperCase(java.util.Locale.ROOT) + "\"}";
        assertThrows(TradersPostOAuthException.class, () -> oauth().build().discover());
        // The base URL is taken without its trailing slashes, and that is the issuer the document must carry.
        reply = "{\"issuer\":\"" + base + "\"}";
        assertEquals(base, oauth().baseUrl(base + "/").build().discover().getIssuer());
        reply = "{\"issuer\":\"" + base + "//\"}";
        assertThrows(TradersPostOAuthException.class, () -> oauth().build().discover());
    }

    @Test
    void aSecretMeansClientSecretPost() throws Exception {
        oauth().clientId("a").clientSecret("s").build().refresh("r");
        assertEquals("s", last().form().get("client_secret"));
        assertEquals("a", last().form().get("client_id"));
        assertNull(last().header("Authorization"));
    }

    @Test
    void jacksonLeavesTheTokensAndTheClientSecretOut() throws Exception {
        TokenSet set = new TokenSet("access-secret", "Bearer", "refresh-secret", Collections.singletonList("read:account"), Instant.now());
        reply = "{\"client_id\":\"app-1\",\"client_secret\":\"registered-secret\"}";
        RegisteredClient registered = oauth().build().register("x", Collections.singletonList("https://a/cb"), ClientAuthMethod.CLIENT_SECRET_POST);
        assertEquals("registered-secret", registered.getClientSecret());

        for (Object value : new Object[] {set, registered}) {
            String json = MAPPER.copy().findAndRegisterModules().writeValueAsString(value);
            assertFalse(json.contains("secret"), json);
            String plain = MAPPER.writeValueAsString(value);
            assertFalse(plain.contains("secret"), plain);
        }
    }

    @Test
    void theModelsThatHoldASecretDoNotPrintIt() throws Exception {
        String url = MAPPER.readValue("{\"webhook_id\":\"w1\",\"url\":\"https://hooks.example/w1/the-password\"}", io.traderspost.model.WebhookUrl.class).toString();
        assertTrue(url.contains("w1") && !url.contains("the-password"), url);
        String endpoint = new io.traderspost.model.StreamingEndpoint().url("wss://stream.example").ticket("the-ticket").toString();
        assertTrue(endpoint.contains("stream.example") && !endpoint.contains("the-ticket"), endpoint);
    }

    @Test
    void noPrintedFormOfTheHelpersOrTheirErrorsShowsASecret() {
        String secret = "sup3r-s3cret-value";
        OAuth.Builder builder = oauth().clientId("app-1").clientSecret(secret).authorizationEndpoint(base + "/oauth/authorize");
        assertFalse(builder.toString().contains(secret), builder.toString());
        assertFalse(builder.build().toString().contains(secret));
        AuthorizationRequest request = builder.build().newAuthorizationRequest("https://app.example/cb", Scope.defaults());
        assertFalse(request.toString().contains(request.getCodeVerifier()));
        TokenSet set = new TokenSet("access-secret", "Bearer", "refresh-secret", Collections.singletonList("read:account"), Instant.now());
        assertFalse(set.toString().contains("access-secret") || set.toString().contains("refresh-secret"));

        status = 400;
        reply = "{\"error\":\"invalid_grant\"}";
        TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> builder.build().exchange("the-code-1", "https://a/cb", verifier()));
        for (String text : new String[] {refusal.getMessage(), refusal.toString(), String.valueOf(refusal.getDescription())}) {
            assertFalse(text.contains(secret) || text.contains("the-code-1") || text.contains(verifier()), text);
        }
        TradersPostOAuthException callback = assertThrows(TradersPostOAuthException.class, () -> OAuth.parseCallback("https://a.example/cb?code=the-code-2&state=other&iss=i", "s", "i"));
        assertFalse(callback.getMessage().contains("the-code-2"));
    }

    @Test
    void aTokenSetThatWasStoredAndIsRebuiltAnswersExpiredCorrectly() {
        Instant later = Instant.now().plus(Duration.ofHours(1));
        TokenSet rebuilt = new TokenSet("a", "Bearer", "r", Arrays.asList("read:account"), later);
        assertEquals(later, rebuilt.getExpiresAt().get());
        assertFalse(rebuilt.expired(Duration.ofMinutes(5)));
        assertTrue(rebuilt.expired(Duration.ofHours(2)));
        assertTrue(new TokenSet("a", "Bearer", null, null, Instant.now().minusSeconds(1)).expired(Duration.ZERO));
        assertFalse(new TokenSet("a", "Bearer", null, null, null).expired(Duration.ofDays(3650)));
    }

    @Test
    void aTokenSetStoredAsItsFourFieldsIsRebuiltAndRefreshes() throws Exception {
        TokenSet first = oauth().clientId("app-1").build().refresh("r0");
        // Store the four fields yourself ...
        String accessToken = first.getAccessToken();
        String refreshToken = first.getRefreshToken();
        Instant expiresAt = first.getExpiresAt().get();
        List<String> scopes = first.getScopes();
        // ... and rebuild the set with its constructor.
        TokenSet rebuilt = new TokenSet(accessToken, "Bearer", refreshToken, scopes, expiresAt);
        assertEquals(accessToken, rebuilt.getAccessToken());
        assertEquals(scopes, rebuilt.getScopes());
        assertEquals(expiresAt, rebuilt.getExpiresAt().get());
        TokenSet renewed = oauth().clientId("app-1").build().refresh(rebuilt.getRefreshToken());
        assertEquals("r2", last().form().get("refresh_token"));
        assertEquals("a1", renewed.getAccessToken());
    }

    @Test
    void aMissingRefreshTokenOrCodeIsAnInvalidArgumentAndSendsNothing() {
        OAuth oauth = oauth().clientId("app-1").build();
        assertThrows(TradersPostInvalidArgumentException.class, () -> oauth.refresh((String) null));
        assertThrows(TradersPostInvalidArgumentException.class, () -> oauth.refresh(""));
        assertThrows(TradersPostInvalidArgumentException.class, () -> oauth.exchange(null, "https://a/cb", verifier()));
        assertThrows(TradersPostInvalidArgumentException.class, () -> oauth.exchange("", "https://a/cb", verifier()));
        assertTrue(seen.isEmpty());
    }

    @Test
    void anEndpointTheServerLeavesBlankDoesNotReplaceOneThatWasSet() throws Exception {
        reply = "{\"issuer\":\"" + base + "\",\"authorization_endpoint\":\"\",\"token_endpoint\":\"  \"}";
        OAuthMetadata blank = oauth().build().discover();
        reply = "{\"issuer\":\"" + base + "\"}";
        OAuthMetadata missing = oauth().build().discover();
        for (OAuthMetadata metadata : new OAuthMetadata[] {blank, missing}) {
            OAuth oauth = OAuth.builder().clientId("app-1").authorizationEndpoint("https://mine.example/authorize").tokenEndpoint(base + "/mine/token").registrationEndpoint(base + "/mine/register").withMetadata(metadata).build();
            assertTrue(oauth.newAuthorizationRequest("https://app.example/cb", Scope.defaults()).getUrl().startsWith("https://mine.example/authorize?"));
            seen.clear();
            reply = GOOD_TOKEN;
            oauth.refresh("r1");
            assertEquals("/mine/token", last().path);
        }
        reply = "{\"issuer\":\"" + base + "\",\"token_endpoint\":\"" + base + "/theirs/token\"}";
        OAuthMetadata named = oauth().build().discover();
        reply = GOOD_TOKEN;
        seen.clear();
        OAuth.builder().clientId("app-1").tokenEndpoint(base + "/mine/token").withMetadata(named).build().refresh("r1");
        assertEquals("/theirs/token", last().path);
    }

    @Test
    void discoveryAndRegistrationReadAndSendWhatTheStandardsSay() throws Exception {
        reply = "{\"issuer\":\"" + base + "\",\"authorization_endpoint\":\"https://app.example/oauth/authorize\",\"token_endpoint\":\"" + base + "/oauth/token\",\"registration_endpoint\":\"https://api.example/oauth/register\",\"scopes_supported\":[\"read:account\"],\"authorization_response_iss_parameter_supported\":true,\"client_id_metadata_document_supported\":true}";
        OAuth oauth = oauth().build();
        OAuthMetadata meta = oauth.discover();
        assertEquals("/.well-known/oauth-authorization-server", last().path);
        assertEquals(base, meta.getIssuer());
        assertTrue(meta.isAuthorizationResponseIssParameterSupported());
        assertTrue(meta.isClientIdMetadataDocumentSupported());
        assertEquals(1, meta.getScopesSupported().size());
        assertNull(last().header("Authorization"));

        OAuth discovered = oauth().clientId("app-1").withMetadata(meta).build();
        assertTrue(discovered.newAuthorizationRequest("https://app.example/cb", Scope.defaults()).getUrl().startsWith("https://app.example/oauth/authorize?"));
        status = 200;
        reply = GOOD_TOKEN;
        discovered.refresh("r");
        assertEquals("/oauth/token", last().path);

        status = 201;
        reply = "{\"client_id\":\"new-1\",\"client_secret\":\"s3\",\"client_secret_expires_at\":0,\"redirect_uris\":[\"https://app.example/cb\"],\"token_endpoint_auth_method\":\"client_secret_post\"}";
        RegisteredClient registered = oauth.register("My app", Collections.singletonList("https://app.example/cb"), ClientAuthMethod.CLIENT_SECRET_POST);
        assertEquals("new-1", registered.getClientId());
        assertEquals("s3", registered.getClientSecret());
        assertFalse(registered.toString().contains("s3"));
        assertEquals("POST", last().method);
        assertEquals("/oauth/register", last().path);
        assertEquals("application/json", last().header("Content-Type"));
        JsonNode sent = MAPPER.readTree(last().body);
        assertEquals("client_secret_post", sent.get("token_endpoint_auth_method").asText());
        assertEquals("My app", sent.get("client_name").asText());
        assertEquals(Collections.singletonList("https://app.example/cb"), names(sent.get("redirect_uris")));
        assertEquals(3, sent.size());
        oauth.register(null, Collections.singletonList("https://app.example/cb"));
        JsonNode publicBody = MAPPER.readTree(last().body);
        assertEquals("none", publicBody.get("token_endpoint_auth_method").asText());
        assertFalse(publicBody.has("client_name"));
        assertThrows(TradersPostInvalidArgumentException.class, () -> oauth.register("x", Collections.<String>emptyList(), null));
        int sentBefore = seen.size();
        assertThrows(TradersPostInvalidArgumentException.class, () -> oauth.register("x", Collections.singletonList("https://a/cb"), ClientAuthMethod.CLIENT_SECRET_BASIC));
        assertEquals(sentBefore, seen.size(), "a refused registration method sent a request");
        reply = "{}";
        assertEquals(TradersPostOAuthException.BAD_RESPONSE, assertThrows(TradersPostOAuthException.class, () -> oauth.register("x", Collections.singletonList("https://a/cb"))).getCode());
    }

    @Test
    void theProtectedResourceIsReadFromTheDefaultAddressOrTheOneAChallengeNames() {
        reply = "{\"resource\":\"https://api.example/\",\"authorization_servers\":[\"https://api.example\"],\"bearer_methods_supported\":[\"header\"]}";
        OAuth oauth = oauth().build();
        ProtectedResourceMetadata meta = oauth.protectedResource();
        assertEquals("https://api.example", meta.getAuthorizationServers().get(0));
        assertEquals("/.well-known/oauth-protected-resource", last().path);
        String named = OAuth.resourceMetadataUrl("Bearer realm=\"api\", error=\"invalid_token\", resource_metadata=\"" + base + "/custom\"").get();
        assertEquals(base + "/custom", named);
        oauth.protectedResourceAt(named);
        assertEquals("/custom", last().path);
        assertFalse(OAuth.resourceMetadataUrl("Bearer realm=\"api\"").isPresent());
        assertFalse(OAuth.resourceMetadataUrl(null).isPresent());
        assertThrows(TradersPostInvalidArgumentException.class, () -> oauth.protectedResourceAt("file:///etc/passwd"));
    }

    @Test
    void aClientMetadataDocumentIsValidatedAndWrittenAsAPublicApp() throws Exception {
        List<String> redirects = Collections.singletonList("https://app.example/cb");
        JsonNode json = MAPPER.readTree(new ClientMetadataDocument("https://app.example/oauth/client.json", "My app", redirects).toJson());
        assertEquals("https://app.example/oauth/client.json", json.get("client_id").asText());
        assertEquals("none", json.get("token_endpoint_auth_method").asText());
        assertEquals("My app", json.get("client_name").asText());
        assertEquals(Arrays.asList("authorization_code", "refresh_token"), names(json.get("grant_types")));
        assertEquals(Collections.singletonList("code"), names(json.get("response_types")));
        // The server accepts a path of just "/".
        assertEquals("https://app.example/", MAPPER.readTree(new ClientMetadataDocument("https://app.example/", "x", redirects).toJson()).get("client_id").asText());
        for (ClientMetadataDocument bad : Arrays.asList(
            new ClientMetadataDocument("http://app.example/c.json", "x", redirects),
            new ClientMetadataDocument("https://app.example", "x", redirects),
            new ClientMetadataDocument("https://app.example/c.json#f", "x", redirects),
            new ClientMetadataDocument("https://app.example/c.json#", "x", redirects),
            new ClientMetadataDocument("https://app.example/#/c.json", "x", redirects),
            new ClientMetadataDocument(null, "x", redirects),
            new ClientMetadataDocument("https://app.example/c.json", "", redirects),
            new ClientMetadataDocument("https://app.example/c.json", "x", Collections.<String>emptyList()),
            new ClientMetadataDocument("https://app.example/c.json", "x", Collections.nCopies(21, "https://a/cb")))) {
            assertThrows(TradersPostInvalidArgumentException.class, bad::toJson);
        }
    }

    @Test
    void aClientMetadataDocumentIsHeldToTheRulesOfTheServer() {
        List<String> redirects = Collections.singletonList("https://app.example/cb");
        String longId = "https://app.example/" + "a".repeat(81);
        assertEquals(101, longId.length());
        for (String id : new String[] {longId, "https://app.example/c.json?x=1", "https://app.example/c.json?", "https://user@app.example/c.json", "https://user:pw@app.example/c.json",
            "https://app.example/a/./c.json", "https://app.example/a/../c.json", "https://app.example/a/%2e%2E/c.json", "https://app.example/a/%2e/c.json", "https://app.example/c.json/..", "https://app.example/ c.json", "https://app.example\\c.json"}) {
            assertThrows(TradersPostInvalidArgumentException.class, new ClientMetadataDocument(id, "x", redirects)::toJson, id);
        }
        new ClientMetadataDocument("https://app.example/" + "a".repeat(80), "x", redirects).toJson();
        new ClientMetadataDocument("https://app.example/a/.well-known/c.json", "x", redirects).toJson();
        assertThrows(TradersPostInvalidArgumentException.class, new ClientMetadataDocument("https://app.example/c.json", "n".repeat(101), redirects)::toJson);
        new ClientMetadataDocument("https://app.example/c.json", "n".repeat(100), redirects).toJson();
        for (String redirect : new String[] {"http://app.example/cb", "http://app.localhost/cb", "http://localhost.example/cb", "ftp://app.example/cb", "javascript:alert(1)", "javascript://x/%0aalert(1)", "data:text/html,x", "file:///etc/passwd",
            "https://app.example/cb#frag", "https://u:p@app.example/cb", "/cb", "app.example/cb", "mailto:x@y.z", "myapp:/cb", "com.example.app:", "com.example.app:cb", "https://app.example/" + "a".repeat(2050), "https://app.example/c b", ""}) {
            assertThrows(TradersPostInvalidArgumentException.class, new ClientMetadataDocument("https://app.example/c.json", "x", Collections.singletonList(redirect))::toJson, redirect);
        }
        for (String redirect : new String[] {"https://app.example/cb", "http://localhost/cb", "http://127.0.0.1:8123/cb", "http://[::1]:8123/cb", "com.example.app:/oauth2redirect", "com.example.app://cb"}) {
            new ClientMetadataDocument("https://app.example/c.json", "x", Collections.singletonList(redirect)).toJson();
        }
    }

    @Test
    void aRegistrationAnswerWithWrongSecondaryTypesStillKeepsTheSecret() throws Exception {
        reply = "{\"client_id\":\"c1\",\"client_secret\":\"keep-me\",\"client_id_issued_at\":1.5,\"client_secret_expires_at\":\"never\",\"client_name\":7,\"redirect_uris\":\"x\",\"grant_types\":{},\"response_types\":[1,\"code\"],\"token_endpoint_auth_method\":false}";
        RegisteredClient registered = oauth().build().register("x", Collections.singletonList("https://app.example/cb"), ClientAuthMethod.CLIENT_SECRET_POST);
        assertEquals("c1", registered.getClientId());
        assertEquals("keep-me", registered.getClientSecret());
        assertEquals(1, registered.getClientIdIssuedAt());
        assertEquals(0, registered.getClientSecretExpiresAt());
        assertNull(registered.getClientName());
        assertTrue(registered.getRedirectUris().isEmpty());
        assertEquals(Collections.singletonList("code"), registered.getResponseTypes());
        reply = "{\"client_secret\":\"x\"}";
        assertThrows(TradersPostOAuthException.class, () -> oauth().build().register("x", Collections.singletonList("https://app.example/cb")));
    }

    @Test
    void aClientMetadataDocumentLeavesOutWhatIsEmpty() throws Exception {
        List<String> redirects = Collections.singletonList("https://app.example/cb");
        JsonNode bare = MAPPER.readTree(new ClientMetadataDocument("https://app.example/c.json", "x", redirects, "", "").toJson());
        assertFalse(bare.has("client_uri"));
        assertFalse(bare.has("logo_uri"));
        JsonNode full = MAPPER.readTree(new ClientMetadataDocument("https://app.example/c.json", "x", redirects, "https://app.example", "https://app.example/logo.png").toJson());
        assertEquals("https://app.example", full.get("client_uri").asText());
        assertEquals("https://app.example/logo.png", full.get("logo_uri").asText());
    }

    @Test
    void theTokensAreNotInTheTextOfATokenSet() {
        String text = new TokenSet("secret-access", "Bearer", "secret-refresh", Collections.singletonList("read:account"), Instant.now()).toString();
        assertFalse(text.contains("secret"), text);
    }

    /** Answers one request with the bytes given and then ends the connection, however much of the answer they are. */
    private String answerThenEnd(String answer) throws java.io.IOException {
        java.net.ServerSocket server = new java.net.ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress());
        Thread serving = new Thread(() -> {
            try (server; java.net.Socket socket = server.accept()) {
                socket.getInputStream().read(new byte[65536]);
                socket.getOutputStream().write(answer.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                socket.getOutputStream().flush();
                socket.shutdownOutput();
                socket.getInputStream().readAllBytes();
            } catch (java.io.IOException ignored) {
                // The client went away: the test says what it saw.
            }
        });
        serving.setDaemon(true);
        serving.start();
        return "http://127.0.0.1:" + server.getLocalPort();
    }

    @Test
    void aWholeTokenAnswerIsKeptWhenTheConnectionThenBreaks() throws Exception {
        String token = "{\"access_token\":\"a2\",\"refresh_token\":\"r2\",\"token_type\":\"Bearer\",\"expires_in\":3600}";
        String head = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n";
        String[] broken = {
            head + "Transfer-Encoding: chunked\r\n\r\n" + Integer.toHexString(token.length()) + "\r\n" + token + "\r\n",
            head + "Content-Length: " + (token.length() + 10) + "\r\n\r\n" + token,
        };
        for (String answer : broken) {
            assertEquals("r2", OAuth.builder().clientId("app-1").baseUrl(answerThenEnd(answer)).build().refresh("r1").getRefreshToken(), answer);
        }
        OAuth cut = OAuth.builder().clientId("app-1").baseUrl(answerThenEnd(head + "Content-Length: " + token.length() + "\r\n\r\n" + token.substring(0, token.length() - 1))).build();

        assertThrows(io.traderspost.TradersPostConnectionException.class, () -> cut.refresh("r1"));
    }
}
