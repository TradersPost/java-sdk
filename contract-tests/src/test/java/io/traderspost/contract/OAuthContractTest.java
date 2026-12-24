package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.traderspost.AuthorizationRequest;
import io.traderspost.ClientAuthMethod;
import io.traderspost.OAuth;
import io.traderspost.OAuthMetadata;
import io.traderspost.ProtectedResourceMetadata;
import io.traderspost.RegisteredClient;
import io.traderspost.Scope;
import io.traderspost.TokenSet;
import io.traderspost.TradersPostOAuthException;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

/**
 * Runs the OAuth helpers against the mock TradersPost API (contract/server.js). Set CONTRACT_BASE_URL to its address; without it the
 * tests are skipped. CI sets it and fails if it is missing.
 */
@ResourceLock("mock-api")
class OAuthContractTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private String baseUrl;

    @BeforeEach
    void setUp() throws Exception {
        String url = System.getenv("CONTRACT_BASE_URL");
        Assumptions.assumeTrue(url != null && !url.isEmpty(), "CONTRACT_BASE_URL is not set: start `node contract/server.js 8089` and set it to run the contract tests");
        baseUrl = url.replaceAll("/+$", "");
        mock("/__reset");
    }

    private JsonNode mock(String path) throws Exception {
        HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(URI.create(baseUrl + path)).GET().build(), HttpResponse.BodyHandlers.ofString());
        return MAPPER.readTree(response.body());
    }

    private OAuth.Builder oauth(String clientId) {
        return OAuth.builder().baseUrl(baseUrl).clientId(clientId);
    }

    /** The bodies the mock recorded for a path, oldest first. */
    private List<String> bodiesTo(String path) throws Exception {
        List<String> found = new ArrayList<>();
        for (JsonNode request : mock("/__requests")) {
            if (path.equals(request.get("path").asText())) {
                found.add(request.get("body").asText());
            }
        }
        return found;
    }

    private static Map<String, String> pairs(String encoded) throws Exception {
        Map<String, String> values = new LinkedHashMap<>();
        for (String pair : encoded.split("&")) {
            int equals = pair.indexOf('=');
            values.put(URLDecoder.decode(pair.substring(0, equals), "UTF-8"), URLDecoder.decode(pair.substring(equals + 1), "UTF-8"));
        }
        return values;
    }

    @Test
    void signingInFromTheAuthorizationRequestToARefreshedToken() throws Exception {
        OAuthMetadata meta = oauth("contract-public").build().discover();
        assertTrue(meta.isAuthorizationResponseIssParameterSupported());
        assertTrue(meta.getTokenEndpoint().endsWith("/oauth/token"));
        assertEquals(baseUrl, meta.getIssuer());
        OAuth oauth = oauth("contract-public").withMetadata(meta).build();

        AuthorizationRequest request = oauth.newAuthorizationRequest("https://app.example/cb", Scope.defaults(), null, null);
        assertTrue(request.getUrl().startsWith(meta.getAuthorizationEndpoint() + "?"), request.getUrl());

        String code = OAuth.parseCallback("https://app.example/cb?code=contract-code&state=" + URLEncoder.encode(request.getState(), "UTF-8") + "&iss=" + URLEncoder.encode(meta.getIssuer(), "UTF-8"), request.getState(), meta.getIssuer());
        TokenSet set = oauth.exchange(code, "https://app.example/cb", request.getCodeVerifier());
        assertEquals("contract-access-1", set.getAccessToken());
        assertEquals("contract-refresh", set.getRefreshToken());
        assertFalse(set.expired(Duration.ZERO));
        Map<String, String> sent = pairs(bodiesTo("/oauth/token").get(0));
        String challenge = pairs(URI.create(request.getUrl()).getRawQuery()).get("code_challenge");
        assertEquals(challenge, OAuth.codeChallenge(sent.get("code_verifier")), "the code_challenge of the authorization URL is not S256 of the verifier that was sent");
        assertEquals(request.getCodeVerifier(), sent.get("code_verifier"));

        TokenSet renewed = oauth.refresh(set.getRefreshToken(), Collections.singletonList(Scope.READ_ACCOUNT), null);
        assertEquals("contract-access-2", renewed.getAccessToken());
        assertEquals("contract-refresh-2", renewed.getRefreshToken());
        assertEquals(Collections.singletonList("read:account"), renewed.getScopes());
    }

    @Test
    void aConfidentialAppProvesItselfAsPostOrBasicAndAWrongSecretIsRefused() {
        for (ClientAuthMethod method : new ClientAuthMethod[] {ClientAuthMethod.CLIENT_SECRET_POST, ClientAuthMethod.CLIENT_SECRET_BASIC}) {
            oauth("contract-confidential").clientSecret("contract-secret").clientAuth(method).build().refresh("contract-refresh");
            OAuth wrong = oauth("contract-confidential").clientSecret("wrong").clientAuth(method).build();
            TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> wrong.refresh("contract-refresh"));
            assertEquals("invalid_client", refusal.getCode(), method.toString());
            assertEquals(401, refusal.getStatus(), method.toString());
            assertEquals(method == ClientAuthMethod.CLIENT_SECRET_BASIC, refusal.getChallenge() != null && refusal.getChallenge().startsWith("Basic"), method + ": " + refusal.getChallenge());
        }
    }

    private static void refused(String name, String code, Runnable call) {
        TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, call::run, name);
        assertEquals(code, refusal.getCode(), name);
        assertEquals(400, refusal.getStatus(), name);
    }

    @Test
    void theErrorsOfTheTokenEndpointAreOAuthErrors() {
        OAuth oauth = oauth("contract-public").build();
        String verifier = OAuth.newCodeVerifier();
        refused("a used code", "invalid_grant", () -> oauth.exchange("contract-used-code", "https://a/cb", verifier));
        refused("a revoked refresh token", "invalid_grant", () -> oauth.refresh("contract-revoked"));
        refused("a scope the grant never had", "invalid_scope", () -> oauth.refreshWithScopeNames("contract-refresh", Collections.singletonList("read:everything"), null));
        refused("another resource", "invalid_target", () -> oauth.refresh("contract-refresh", null, "https://other.example/"));

        OAuth limited = oauth("contract-limited").build();
        TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> limited.refresh("contract-refresh"));
        assertEquals("temporarily_unavailable", refusal.getCode());
        assertEquals(429, refusal.getStatus());
        assertEquals(Duration.ofSeconds(1), refusal.getRetryAfter().get());
    }

    @Test
    void theRefreshTokenRotatesAndAnOldOneRevokesTheChain() {
        OAuth oauth = oauth("contract-public").build();
        String chain = "contract-rot-java";

        TokenSet first = oauth.refresh(chain + ".0");
        assertEquals(chain + ".1", first.getRefreshToken());
        TokenSet second = oauth.refresh(first.getRefreshToken());
        assertEquals(chain + ".2", second.getRefreshToken());

        refused("an old refresh token", "invalid_grant", () -> oauth.refresh(chain + ".0"));
        refused("the newest refresh token of a revoked chain", "invalid_grant", () -> oauth.refresh(chain + ".2"));
    }

    @Test
    void registeringAnAppAndReadingTheProtectedResource() {
        OAuth oauth = OAuth.builder().baseUrl(baseUrl).build();
        RegisteredClient publicApp = oauth.register("My app", Collections.singletonList("https://app.example/cb"));
        assertEquals("contract-public", publicApp.getClientId());
        assertNull(publicApp.getClientSecret());
        RegisteredClient confidential = oauth.register(null, Collections.singletonList("https://app.example/cb"), ClientAuthMethod.CLIENT_SECRET_POST);
        assertEquals("contract-secret", confidential.getClientSecret());
        assertFalse(confidential.toString().contains("contract-secret"));
        TradersPostOAuthException refusal = assertThrows(TradersPostOAuthException.class, () -> oauth.register("x", Collections.nCopies(21, "https://app.example/cb"), null));
        assertEquals("invalid_redirect_uri", refusal.getCode());

        ProtectedResourceMetadata resource = oauth.protectedResource();
        assertEquals(1, resource.getAuthorizationServers().size());
    }
}
