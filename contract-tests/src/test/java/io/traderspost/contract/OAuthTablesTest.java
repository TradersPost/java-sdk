package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.traderspost.AuthorizationRequest;
import io.traderspost.ClientMetadataDocument;
import io.traderspost.OAuth;
import io.traderspost.OAuthMetadata;
import io.traderspost.RegisteredClient;
import io.traderspost.Scope;
import io.traderspost.TokenSet;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConfigurationException;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostInvalidArgumentException;
import io.traderspost.TradersPostOAuthException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The shared tables of oauth-vectors.json (addresses, lifetimes, retryAfter, tokens, registrations, clientMetadata, api): every case is read from the file, none is copied here. */
class OAuthTablesTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private JsonNode vectors;
    private HttpServer server;
    private int status = 200;
    private String reply = "{}";
    private final Map<String, String> replyHeaders = new LinkedHashMap<>();
    private String base;

    @BeforeEach
    void setUp() throws Exception {
        try (InputStream stream = OAuthTablesTest.class.getResourceAsStream("/oauth-vectors.json")) {
            vectors = MAPPER.readTree(stream);
        }
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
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
        return OAuth.builder().baseUrl(base).clientId("app-1");
    }

    private long cap() {
        return vectors.get("capSeconds").asLong();
    }

    private Iterable<JsonNode> cases(String table) {
        JsonNode cases = vectors.get(table).get("cases");
        assertTrue(cases.size() > 0, table);
        return cases;
    }

    private static void assertPrintsNoSecret(Throwable failure, String url) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            String text = cause.getMessage() + " " + cause;
            assertFalse(text.contains("pw"), url + ": " + text);
        }
    }

    @Test
    void addresses() {
        FakeHttpClient fake = new FakeHttpClient().answer(200, "{\"resource\":\"https://r.example.test\"}");
        for (JsonNode c : cases("addresses")) {
            String url = c.get("url").asText();
            String name = c.get("name").asText();
            boolean ok = c.get("ok").asBoolean();
            List<Consumer<String>> settings = Arrays.<Consumer<String>>asList(
                a -> OAuth.builder().baseUrl(a).build(),
                a -> OAuth.builder().authorizationEndpoint(a).build(),
                a -> OAuth.builder().tokenEndpoint(a).build(),
                a -> OAuth.builder().registrationEndpoint(a).build());
            for (Consumer<String> setting : settings) {
                if (ok) {
                    setting.accept(url);
                } else {
                    TradersPostConfigurationException refusal = assertThrows(TradersPostConfigurationException.class, () -> setting.accept(url), name);
                    assertPrintsNoSecret(refusal, url);
                }
            }
            OAuth helpers = OAuth.builder().baseUrl("https://api.example.test").httpClient(fake).build();
            if (ok) {
                assertNotNull(helpers.protectedResourceAt(url), name);
            } else {
                TradersPostInvalidArgumentException refusal = assertThrows(TradersPostInvalidArgumentException.class, () -> helpers.protectedResourceAt(url), name);
                assertPrintsNoSecret(refusal, url);
            }
        }
    }

    private TokenSet tokenWith(String expiresIn) {
        reply = "{\"access_token\":\"a1\",\"token_type\":\"Bearer\"" + (expiresIn == null ? "" : ",\"expires_in\":" + expiresIn) + "}";
        return oauth().build().exchange("c1", "https://app.example/cb", vectors.get("pkce").get("verifier").asText());
    }

    @Test
    void lifetimes() throws Exception {
        for (JsonNode c : cases("lifetimes")) {
            String name = c.get("name").asText();
            TokenSet set = tokenWith(c.path("absent").asBoolean() ? null : MAPPER.writeValueAsString(c.get("expiresIn")));
            JsonNode expect = c.get("expect");
            if (expect.isNumber() || "capped".equals(expect.asText())) {
                long seconds = expect.isNumber() ? expect.asLong() : cap();
                assertTrue(set.getExpiresAt().isPresent(), name);
                long actual = Duration.between(Instant.now(), set.getExpiresAt().get()).getSeconds();
                assertTrue(Math.abs(actual - seconds) <= 2, name + ": " + actual + " vs " + seconds);
                assertFalse(set.expired(Duration.ZERO), name);
                assertTrue(set.expired(Duration.ofSeconds(seconds + 10)), name);
            } else if ("now".equals(expect.asText())) {
                assertTrue(set.getExpiresAt().isPresent(), name);
                assertTrue(set.expired(Duration.ZERO), name);
            } else {
                assertEquals("none", expect.asText(), name);
                assertFalse(set.getExpiresAt().isPresent(), name);
                assertFalse(set.expired(Duration.ofSeconds(Long.MAX_VALUE)), name);
            }
        }
    }

    private static Duration waitOfClient(String header) {
        FakeHttpClient http = new FakeHttpClient().answer(429, "{}", "Retry-After", header);
        TradersPostClient client = TradersPostClient.builder().token("t").baseUrl("http://localhost").httpClient(http).timeout(Duration.ofSeconds(10)).build();
        TradersPostException error = assertThrows(TradersPostException.class, () -> client.account().get(), header);
        return error.getRetryAfter().orElse(null);
    }

    private Duration waitOfOAuth(String header) {
        status = 429;
        reply = "{\"error\":\"temporarily_unavailable\"}";
        replyHeaders.put("Retry-After", header);
        return assertThrows(TradersPostOAuthException.class, () -> oauth().build().refresh("r1"), header).getRetryAfter().orElse(null);
    }

    @Test
    void retryAfter() {
        for (JsonNode c : cases("retryAfter")) {
            String header = c.get("header").asText();
            JsonNode expect = c.get("expect");
            for (Duration found : new Duration[] {waitOfOAuth(header), waitOfClient(header)}) {
                String name = c.get("name").asText() + " (" + header + ")";
                if (expect.isNumber()) {
                    assertEquals(Duration.ofSeconds(expect.asLong()), found, name);
                } else if ("capped".equals(expect.asText())) {
                    assertEquals(Duration.ofSeconds(cap()), found, name);
                } else {
                    assertEquals("none", expect.asText(), name);
                    assertNull(found, name);
                }
            }
        }
    }

    @Test
    void tokens() {
        for (JsonNode c : cases("tokens")) {
            String name = c.get("name").asText();
            status = 200;
            reply = c.get("body").toString();
            if (c.has("failure")) {
                TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> oauth().build().exchange("c1", "https://app.example/cb", vectors.get("pkce").get("verifier").asText()), name);
                assertEquals(c.get("failure").asText(), refusal.getCode(), name);
                continue;
            }
            JsonNode expect = c.get("expect");
            TokenSet set = oauth().build().exchange("c1", "https://app.example/cb", vectors.get("pkce").get("verifier").asText());
            assertEquals(expect.get("accessToken").asText(), set.getAccessToken(), name);
            assertEquals(expect.get("tokenType").asText(), set.getTokenType(), name);
            if (expect.get("refreshToken").isNull()) {
                assertNull(set.getRefreshToken(), name);
            } else {
                assertEquals(expect.get("refreshToken").asText(), set.getRefreshToken(), name);
            }
            List<String> scopes = new ArrayList<>();
            expect.get("scopes").forEach(scope -> scopes.add(scope.asText()));
            assertEquals(scopes, set.getScopes(), name);
            assertEquals("set".equals(expect.get("expires").asText()), set.getExpiresAt().isPresent(), name);
        }
    }

    @Test
    void registrations() {
        for (JsonNode c : cases("registrations")) {
            String name = c.get("name").asText();
            status = 201;
            reply = c.get("body").toString();
            List<String> redirects = Collections.singletonList("https://app.example/cb");
            if (c.has("failure")) {
                TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> oauth().build().register("x", redirects), name);
                assertEquals(c.get("failure").asText(), refusal.getCode(), name);
                continue;
            }
            RegisteredClient registered = oauth().build().register("x", redirects);
            JsonNode expect = c.get("expect");
            assertEquals(expect.get("clientId").asText(), registered.getClientId(), name);
            if (expect.get("clientSecret").isNull()) {
                assertNull(registered.getClientSecret(), name);
            } else {
                assertEquals(expect.get("clientSecret").asText(), registered.getClientSecret(), name);
            }
        }
    }

    @Test
    void clientMetadata() {
        for (JsonNode c : cases("clientMetadata")) {
            String name = c.get("name").asText();
            List<String> redirects = new ArrayList<>();
            c.get("redirectUris").forEach(uri -> redirects.add(uri.asText()));
            ClientMetadataDocument document = new ClientMetadataDocument(c.get("clientId").asText(), c.get("clientName").asText(), redirects);
            if (c.get("ok").asBoolean()) {
                assertNotNull(document.toJson(), name);
            } else {
                assertThrows(TradersPostInvalidArgumentException.class, document::toJson, name);
            }
        }
    }

    /** The names of this language in a section of the manifest; a null entry is no equivalent here and is left out. */
    private Map<String, String> javaNames(String section) {
        Map<String, String> names = new TreeMap<>();
        JsonNode entries = vectors.get("api").get(section);
        for (Iterator<String> keys = entries.fieldNames(); keys.hasNext();) {
            String key = keys.next();
            JsonNode java = entries.get(key).isObject() ? entries.get(key).get("java") : entries.get(key);
            if (java != null && !java.isNull()) {
                names.put(section + "." + key, java.asText());
            }
        }
        return names;
    }

    /** The manifest's names for Java, as this test knows them: a manifest edit must be followed by an edit here. */
    private static final Map<String, String> MIRROR = new TreeMap<>();

    static {
        String[][] names = {
            {"operations.construct", "OAuth.builder"}, {"operations.withMetadata", "withMetadata"}, {"operations.discover", "discover"},
            {"operations.protectedResource", "protectedResource"}, {"operations.protectedResourceAt", "protectedResourceAt"},
            {"operations.resourceMetadataUrl", "resourceMetadataUrl"}, {"operations.newCodeVerifier", "newCodeVerifier"}, {"operations.codeChallenge", "codeChallenge"},
            {"operations.newAuthorizationRequest", "newAuthorizationRequest"}, {"operations.parseCallback", "parseCallback"}, {"operations.exchange", "exchange"},
            {"operations.refresh", "refresh"}, {"operations.register", "register"}, {"operations.clientMetadataDocumentJson", "toJson"},
            {"operations.defaultScopes", "defaults"}, {"operations.tokenSet.expired", "expired"},
            {"types.oauth", "OAuth"}, {"types.config", "OAuth.Builder"}, {"types.error", "TradersPostOAuthException"}, {"types.oauthMetadata", "OAuthMetadata"},
            {"types.protectedResourceMetadata", "ProtectedResourceMetadata"}, {"types.registeredClient", "RegisteredClient"},
            {"types.clientMetadataDocument", "ClientMetadataDocument"}, {"types.authorizationRequest", "AuthorizationRequest"}, {"types.tokenSet", "TokenSet"},
            {"types.scope", "Scope"}, {"types.clientAuthMethod", "ClientAuthMethod"},
            {"errorCodeNames.state_mismatch", "STATE_MISMATCH"}, {"errorCodeNames.issuer_mismatch", "ISSUER_MISMATCH"}, {"errorCodeNames.missing_code", "MISSING_CODE"},
            {"errorCodeNames.bad_response", "BAD_RESPONSE"},
            {"errorFields.code", "getCode"}, {"errorFields.description", "getDescription"}, {"errorFields.status", "getStatus"}, {"errorFields.retryAfter", "getRetryAfter"},
            {"errorFields.challenge", "getChallenge"},
            {"tokenSetFields.accessToken", "getAccessToken"}, {"tokenSetFields.tokenType", "getTokenType"}, {"tokenSetFields.refreshToken", "getRefreshToken"},
            {"tokenSetFields.scopes", "getScopes"}, {"tokenSetFields.expiresAt", "getExpiresAt"},
            {"authorizationRequestFields.url", "getUrl"}, {"authorizationRequestFields.state", "getState"}, {"authorizationRequestFields.codeVerifier", "getCodeVerifier"},
            {"registeredClientFields.clientId", "getClientId"}, {"registeredClientFields.clientSecret", "getClientSecret"},
            {"registeredClientFields.clientIdIssuedAt", "getClientIdIssuedAt"}, {"registeredClientFields.clientSecretExpiresAt", "getClientSecretExpiresAt"},
            {"registeredClientFields.clientName", "getClientName"}, {"registeredClientFields.redirectUris", "getRedirectUris"},
            {"registeredClientFields.grantTypes", "getGrantTypes"}, {"registeredClientFields.responseTypes", "getResponseTypes"},
            {"registeredClientFields.tokenEndpointAuthMethod", "getTokenEndpointAuthMethod"},
            {"scopes.read:account", "READ_ACCOUNT"}, {"scopes.read:trading", "READ_TRADING"}, {"scopes.write:config", "WRITE_CONFIG"},
            {"scopes.write:trading:paper", "WRITE_TRADING_PAPER"}, {"scopes.write:trading:live", "WRITE_TRADING_LIVE"}, {"scopes.stream:market", "STREAM_MARKET"},
            {"scopes.stream:trading", "STREAM_TRADING"}, {"scopes.defaults", "defaults"},
        };
        for (String[] entry : names) {
            MIRROR.put(entry[0], entry[1]);
        }
    }

    private static boolean hasMethod(Class<?> type, String name) {
        for (Method method : type.getDeclaredMethods()) {
            if (method.getName().equals(name) && java.lang.reflect.Modifier.isPublic(method.getModifiers())) {
                return true;
            }
        }
        return false;
    }

    private static void assertMethod(Class<?> type, String name) {
        assertTrue(hasMethod(type, name), type.getSimpleName() + "." + name);
    }

    @Test
    void api() throws Exception {
        JsonNode api = vectors.get("api");
        Map<String, String> manifest = new TreeMap<>();
        for (String section : new String[] {"operations", "types", "errorCodeNames", "errorFields", "tokenSetFields", "authorizationRequestFields", "registeredClientFields", "scopes"}) {
            manifest.putAll(javaNames(section));
        }
        assertEquals(MIRROR, manifest, "the manifest and this test disagree on the names of Java");

        // Operations, found by reflection.
        Map<String, String> operations = javaNames("operations");
        assertEquals("OAuth.builder", operations.get("operations.construct"));
        assertMethod(OAuth.class, "builder");
        assertMethod(OAuth.Builder.class, operations.get("operations.withMetadata"));
        for (String key : new String[] {"discover", "protectedResource", "protectedResourceAt", "newCodeVerifier", "codeChallenge", "newAuthorizationRequest", "parseCallback", "exchange", "refresh", "register"}) {
            assertMethod(OAuth.class, operations.get("operations." + key));
        }
        assertMethod(OAuth.class, operations.get("operations.resourceMetadataUrl"));
        assertMethod(ClientMetadataDocument.class, operations.get("operations.clientMetadataDocumentJson"));
        assertMethod(Scope.class, operations.get("operations.defaultScopes"));
        assertMethod(TokenSet.class, operations.get("operations.tokenSet.expired"));

        // Types.
        Map<String, Class<?>> types = new TreeMap<>();
        types.put("OAuth", OAuth.class);
        types.put("OAuth.Builder", OAuth.Builder.class);
        types.put("TradersPostOAuthException", TradersPostOAuthException.class);
        types.put("OAuthMetadata", OAuthMetadata.class);
        types.put("ProtectedResourceMetadata", io.traderspost.ProtectedResourceMetadata.class);
        types.put("RegisteredClient", RegisteredClient.class);
        types.put("ClientMetadataDocument", ClientMetadataDocument.class);
        types.put("AuthorizationRequest", AuthorizationRequest.class);
        types.put("TokenSet", TokenSet.class);
        types.put("Scope", Scope.class);
        types.put("ClientAuthMethod", io.traderspost.ClientAuthMethod.class);
        for (Map.Entry<String, String> type : javaNames("types").entrySet()) {
            assertNotNull(types.get(type.getValue()), type.getKey());
            assertEquals(type.getValue().replace("OAuth.Builder", "Builder"), types.get(type.getValue()).getSimpleName(), type.getKey());
        }

        // Error codes: the names exist and hold the codes.
        Map<String, String> held = new LinkedHashMap<>();
        held.put("state_mismatch", TradersPostOAuthException.STATE_MISMATCH);
        held.put("issuer_mismatch", TradersPostOAuthException.ISSUER_MISMATCH);
        held.put("missing_code", TradersPostOAuthException.MISSING_CODE);
        held.put("bad_response", TradersPostOAuthException.BAD_RESPONSE);
        List<String> codes = new ArrayList<>();
        api.get("errorCodes").forEach(code -> codes.add(code.asText()));
        assertEquals(codes, new ArrayList<>(held.keySet()));
        for (String code : codes) {
            String member = api.get("errorCodeNames").get(code).get("java").asText();
            assertEquals(code, TradersPostOAuthException.class.getField(member).get(null), member);
        }

        // Fields (getters).
        for (String section : new String[] {"errorFields", "tokenSetFields", "authorizationRequestFields", "registeredClientFields"}) {
            Class<?> owner = section.equals("errorFields") ? TradersPostOAuthException.class : section.equals("tokenSetFields") ? TokenSet.class
                : section.equals("authorizationRequestFields") ? AuthorizationRequest.class : RegisteredClient.class;
            for (Map.Entry<String, String> field : javaNames(section).entrySet()) {
                assertTrue(owner.getMethod(field.getValue()) != null, field.getKey());
            }
        }
        assertEquals(TradersPostException.class, TradersPostOAuthException.class.getMethod("getCode").getDeclaringClass());
        assertMethod(TradersPostOAuthException.class, "getDescription");
        assertMethod(TradersPostOAuthException.class, "getChallenge");

        // Scopes: member names with their strings, and the defaults.
        int seen = 0;
        for (Iterator<String> keys = api.get("scopes").fieldNames(); keys.hasNext();) {
            String key = keys.next();
            String member = api.get("scopes").get(key).get("java").asText();
            if (key.equals("defaults")) {
                List<String> defaults = new ArrayList<>();
                vectors.get("defaultScopes").forEach(value -> defaults.add(value.asText()));
                List<String> given = new ArrayList<>();
                for (Scope each : Scope.defaults()) {
                    given.add(each.getValue());
                }
                assertEquals(defaults, given);
                assertEquals(member, "defaults");
            } else {
                assertEquals(key, Scope.valueOf(member).getValue(), member);
                seen++;
            }
        }
        assertEquals(vectors.get("scopes").size(), seen);
        compileTimeReferences();
    }

    /** Never run: it names every public name of the manifest so that a rename breaks the build. */
    @SuppressWarnings("unused")
    private static void compileTimeReferences() {
        if (true) {
            return;
        }
        OAuth.Builder builder = OAuth.builder();
        OAuth oauth = builder.withMetadata((OAuthMetadata) null).build();
        OAuthMetadata metadata = oauth.discover();
        oauth.protectedResource();
        oauth.protectedResourceAt("");
        OAuth.resourceMetadataUrl("");
        OAuth.newCodeVerifier();
        OAuth.codeChallenge("");
        AuthorizationRequest request = oauth.newAuthorizationRequest("", Scope.defaults(), "", "");
        request.getUrl();
        request.getState();
        request.getCodeVerifier();
        OAuth.parseCallback("", "", "");
        TokenSet set = oauth.exchange("", "", "");
        oauth.refresh("");
        RegisteredClient client = oauth.register("", Collections.<String>emptyList());
        client.getClientId();
        client.getClientSecret();
        client.getClientIdIssuedAt();
        client.getClientSecretExpiresAt();
        client.getClientName();
        client.getRedirectUris();
        client.getGrantTypes();
        client.getResponseTypes();
        client.getTokenEndpointAuthMethod();
        new ClientMetadataDocument("", "", Collections.<String>emptyList()).toJson();
        set.expired(Duration.ZERO);
        set.getAccessToken();
        set.getTokenType();
        set.getRefreshToken();
        set.getScopes();
        set.getExpiresAt();
        TradersPostOAuthException error = null;
        error.getCode();
        error.getDescription();
        error.getStatus();
        error.getRetryAfter();
        error.getChallenge();
        Scope[] all = {Scope.READ_ACCOUNT, Scope.READ_TRADING, Scope.WRITE_CONFIG, Scope.WRITE_TRADING_PAPER, Scope.WRITE_TRADING_LIVE, Scope.STREAM_MARKET, Scope.STREAM_TRADING};
        String[] codes = {TradersPostOAuthException.STATE_MISMATCH, TradersPostOAuthException.ISSUER_MISMATCH, TradersPostOAuthException.MISSING_CODE, TradersPostOAuthException.BAD_RESPONSE};
    }
}
