package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.traderspost.generated.ApiClient;
import io.traderspost.generated.ApiException;
import io.traderspost.generated.api.AccountApi;
import io.traderspost.generated.api.StrategiesApi;
import io.traderspost.generated.model.Account;
import io.traderspost.generated.model.StrategiesEnableOutcome;
import io.traderspost.generated.model.StrategiesEnablePreviewed;
import io.traderspost.generated.model.StrategiesEnableWritten;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Runs the generated client against the mock TradersPost API (contract/server.js). Set CONTRACT_BASE_URL to its address; without
 * it the tests are skipped, so a plain local test run stays green. CI sets it and fails if it is missing.
 */
class ContractTest {
    private static final String TOKEN = "contract-test-token";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private String baseUrl;

    @BeforeEach
    void setUp() throws Exception {
        String url = System.getenv("CONTRACT_BASE_URL");
        Assumptions.assumeTrue(url != null && !url.isEmpty(), "CONTRACT_BASE_URL is not set: start `node contract/server.js 8089` and set it to run the contract tests");
        baseUrl = url.replaceAll("/+$", "");
        get("/__reset");
    }

    private ApiClient client(String token) {
        ApiClient client = new ApiClient();
        client.updateBaseUri(baseUrl);
        client.setRequestInterceptor(request -> request.header("Authorization", "Bearer " + token));
        return client;
    }

    private JsonNode get(String path) throws Exception {
        HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(URI.create(baseUrl + path)).GET().build(), HttpResponse.BodyHandlers.ofString());
        return MAPPER.readTree(response.body());
    }

    @Test
    void accountGetWithTheRightTokenParsesTheAccount() throws Exception {
        Account account = new AccountApi(client(TOKEN)).accountGet();

        assertEquals("9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26", account.getId());
        assertEquals("Wage Capital", account.getName());
        assertEquals(Boolean.TRUE, account.getIsActive());
        assertEquals("America/New_York", account.getTimezone());

        JsonNode seen = get("/__requests");
        assertEquals(1, seen.size());
        assertEquals("Bearer " + TOKEN, seen.get(0).get("headers").get("authorization").asText());
    }

    @Test
    void accountGetWithAWrongTokenRaisesTheTypedApiException() throws Exception {
        ApiException error = assertThrows(ApiException.class, () -> new AccountApi(client("wrong-token")).accountGet());

        assertEquals(401, error.getCode());
        assertEquals("invalid_token", MAPPER.readTree(error.getResponseBody()).get("code").asText());
    }

    @Test
    void strategiesEnableSendsTheIdempotencyKeyAndParsesTheResult() throws Exception {
        // The id parameter of the generated method is a UUID, so "strat-1" cannot be used here; the mock accepts any id.
        UUID id = UUID.fromString("5b1f0c3e-6d2a-4e8b-9a47-0c1d2e3f4a5b");

        StrategiesEnableOutcome outcome = new StrategiesApi(client(TOKEN)).strategiesEnable(id, "key-123", null);

        StrategiesEnableWritten written = outcome.getStrategiesEnableWritten();
        assertNotNull(written);
        assertEquals("false", String.valueOf(written.getDryRun()));
        assertEquals(Boolean.TRUE, written.getResult().getEnabled());
        assertEquals(Boolean.TRUE, written.getResult().getChanged());

        JsonNode seen = get("/__requests");
        assertEquals(1, seen.size());
        JsonNode request = seen.get(0);
        assertEquals("POST", request.get("method").asText());
        assertEquals("/v1/strategies/" + id + "/enable", request.get("path").asText());
        assertEquals("key-123", request.get("headers").get("idempotency-key").asText());
        assertEquals("Bearer " + TOKEN, request.get("headers").get("authorization").asText());
        assertTrue(request.get("query").size() == 0);
    }

    @Test
    void strategiesEnableWithDryRunPicksThePreviewedBranch() throws Exception {
        UUID id = UUID.fromString("5b1f0c3e-6d2a-4e8b-9a47-0c1d2e3f4a5b");

        StrategiesEnableOutcome outcome = new StrategiesApi(client(TOKEN)).strategiesEnable(id, null, true);

        assertInstanceOf(StrategiesEnablePreviewed.class, outcome.getActualInstance());
        StrategiesEnablePreviewed previewed = outcome.getStrategiesEnablePreviewed();
        assertEquals(Boolean.TRUE, previewed.getDryRun());
        assertNull(previewed.getResult());
        assertEquals(1, previewed.getPreview().getWouldChange().size());
        assertEquals("b80bb774-0288-4fda-81f2-01890375a60c", String.valueOf(previewed.getPreview().getWouldChange().get(0).getId()));
        assertEquals("Momentum", previewed.getPreview().getWouldChange().get(0).getName());

        JsonNode seen = get("/__requests");
        assertEquals(1, seen.size());
        assertEquals("POST", seen.get(0).get("method").asText());
        assertEquals("/v1/strategies/" + id + "/enable", seen.get(0).get("path").asText());
        assertEquals("true", seen.get(0).get("query").get("dry_run").asText());
    }
}
