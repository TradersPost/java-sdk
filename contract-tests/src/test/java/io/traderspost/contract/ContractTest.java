package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.traderspost.TradersPostAuthenticationException;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConflictException;
import io.traderspost.TradersPostConnectionException;
import io.traderspost.TradersPostConfigurationException;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostInvalidArgumentException;
import io.traderspost.TradersPostNotFoundException;
import io.traderspost.TradersPostPaymentRequiredException;
import io.traderspost.TradersPostPermissionException;
import io.traderspost.TradersPostRateLimitException;
import io.traderspost.TradersPostServerException;
import io.traderspost.TradersPostValidationException;
import io.traderspost.model.CreateOrderInput;
import io.traderspost.model.CreateStrategyInput;
import io.traderspost.model.OrderSide;
import io.traderspost.model.OrderType;
import io.traderspost.model.QuantityCalculationMethod;
import io.traderspost.model.StopLossLegInput;
import io.traderspost.model.Strategy;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

/**
 * Runs the client against the mock TradersPost API (contract/server.js). Set CONTRACT_BASE_URL to its address; without
 * it the tests are skipped, so a plain local test run stays green. CI sets it and fails if it is missing.
 */
@ResourceLock("mock-api")
class ContractTest {
    private static final String TOKEN = "contract-test-token";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final String STRATEGY = "5b1f0c3e-6d2a-4e8b-9a47-0c1d2e3f4a5b";

    private String baseUrl;

    @BeforeEach
    void setUp() throws Exception {
        String url = System.getenv("CONTRACT_BASE_URL");
        Assumptions.assumeTrue(url != null && !url.isEmpty(), "CONTRACT_BASE_URL is not set: start `node contract/server.js 8089` and set it to run the contract tests");
        baseUrl = url.replaceAll("/+$", "");
        get("/__reset");
    }

    private TradersPostClient client(String token) {
        return TradersPostClient.builder().token(token).baseUrl(baseUrl).build();
    }

    /** The client (it never retries: a refusal is seen at once). */
    private TradersPostClient plain() {
        return TradersPostClient.builder().token(TOKEN).baseUrl(baseUrl).build();
    }

    /** The id a path carries to make the mock answer that status (see contract/server.js). */
    private static String scenario(String suffix) {
        return "00000000-0000-0000-0000-" + suffix;
    }

    private JsonNode get(String path) throws Exception {
        HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(URI.create(baseUrl + path)).GET().build(), HttpResponse.BodyHandlers.ofString());
        return MAPPER.readTree(response.body());
    }

    @Test
    void accountGetWithTheRightTokenParsesTheAccount() throws Exception {
        var account = client(TOKEN).account().get();

        assertEquals("9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26", account.getId());
        assertEquals("Wage Capital", account.getName());
        assertEquals(Boolean.TRUE, account.getIsActive());
        assertEquals("America/New_York", account.getTimezone());

        JsonNode seen = get("/__requests");
        assertEquals(1, seen.size());
        assertEquals("GET", seen.get(0).get("method").asText());
        assertEquals("Bearer " + TOKEN, seen.get(0).get("headers").get("authorization").asText());
        assertTrue(seen.get(0).get("headers").get("user-agent").asText().startsWith("traderspost-java/"));
        assertNull(seen.get(0).get("headers").get("idempotency-key"), "a read carries no Idempotency-Key");
    }

    @Test
    void theUserAgentSuffixIsAppended() throws Exception {
        TradersPostClient.builder().token(TOKEN).baseUrl(baseUrl).userAgentSuffix("my-bot/1.2").build().account().get();

        assertTrue(get("/__requests").get(0).get("headers").get("user-agent").asText().endsWith(" my-bot/1.2"));
    }

    @Test
    void aWrongTokenThrowsTheAuthenticationException() {
        TradersPostAuthenticationException error = assertThrows(TradersPostAuthenticationException.class, () -> client("wrong-token").account().get());

        assertEquals(401, error.getStatus());
        assertEquals("invalid_token", error.getCode());
        assertEquals("The access token is not valid.", error.getMessage());
        assertEquals("7a37f7ba-9385-4701-98a5-f0f9de716dcf", error.getRequestId());
        assertEquals("invalid_token", error.getProblem().getCode());
        assertFalse(error.isRetryable());
    }

    @Test
    void anOperationWhoseBodyIsOptionalSendsAnEmptyObjectNeverTheJsonTextNull() throws Exception {
        var session = client(TOKEN).streaming().open().execute();
        var readiness = client(TOKEN).subscriptions().checkLiveReadiness(STRATEGY).execute();

        assertEquals("traderspost.v1", session.getSubprotocol());
        assertNotNull(readiness);
        JsonNode seen = get("/__requests");
        assertEquals(2, seen.size());
        assertEquals("/v1/streaming/sessions", seen.get(0).get("path").asText());
        assertEquals("{}", seen.get(0).get("body").asText());
        assertEquals("/v1/subscriptions/" + STRATEGY + "/live-readiness", seen.get(1).get("path").asText());
        assertEquals("{}", seen.get(1).get("body").asText());
    }

    @Test
    void strategiesEnableWritesAndSendsAnIdempotencyKeyTheClientMade() throws Exception {
        var enabled = client(TOKEN).strategies().enable(STRATEGY).execute();

        assertEquals(Boolean.TRUE, enabled.getEnabled());
        assertEquals(Boolean.TRUE, enabled.getChanged());

        JsonNode seen = get("/__requests");
        assertEquals(1, seen.size());
        JsonNode request = seen.get(0);
        assertEquals("POST", request.get("method").asText());
        assertEquals("/v1/strategies/" + STRATEGY + "/enable", request.get("path").asText());
        assertEquals(0, request.get("query").size(), "a write is not a dry run");
        UUID.fromString(request.get("headers").get("idempotency-key").asText());
    }

    @Test
    void anIdempotencyKeyOfYoursReplacesTheOneTheClientMakes() throws Exception {
        client(TOKEN).strategies().enable(STRATEGY).idempotencyKey("key-123").execute();

        assertEquals("key-123", get("/__requests").get(0).get("headers").get("idempotency-key").asText());
    }

    @Test
    void previewEnableIsADryRunAndAnswersThePreview() throws Exception {
        var preview = client(TOKEN).strategies().previewEnable(STRATEGY).execute();

        assertEquals(1, preview.getWouldChange().size());
        assertEquals("b80bb774-0288-4fda-81f2-01890375a60c", String.valueOf(preview.getWouldChange().get(0).getId()));
        assertEquals("Momentum", preview.getWouldChange().get(0).getName());

        JsonNode seen = get("/__requests");
        assertEquals(1, seen.size());
        assertEquals("POST", seen.get(0).get("method").asText());
        assertEquals("/v1/strategies/" + STRATEGY + "/enable", seen.get(0).get("path").asText());
        assertEquals("true", seen.get(0).get("query").get("dry_run").asText());
        assertFalse(seen.get(0).get("headers").has("idempotency-key"), "a preview carries no idempotency key");
    }

    @Test
    void strategiesListSendsTheFiltersAndReadsOnePage() throws Exception {
        var page = client(TOKEN).strategies().list().owned(true).limit(1).execute();

        assertEquals(1, page.getData().size());
        assertEquals(Boolean.TRUE, page.getPagination().getHasMore());
        assertEquals("page2", page.getPagination().getNextCursor());

        JsonNode request = get("/__requests").get(0);
        assertEquals("/v1/strategies", request.get("path").asText());
        assertEquals("true", request.get("query").get("owned").asText());
        assertEquals("1", request.get("query").get("limit").asText());
    }

    @Test
    void autoPagingIterableWalksEveryPageAndFollowsTheCursor() throws Exception {
        List<String> ids = new ArrayList<>();
        for (Strategy strategy : client(TOKEN).strategies().list().limit(1).autoPagingIterable()) {
            ids.add(String.valueOf(strategy.getId()));
        }

        assertEquals(2, ids.size());

        JsonNode seen = get("/__requests");
        assertEquals(2, seen.size());
        assertEquals("1", seen.get(0).get("query").get("limit").asText());
        assertNull(seen.get(0).get("query").get("cursor"));
        assertEquals("page2", seen.get(1).get("query").get("cursor").asText());
        assertEquals("1", seen.get(1).get("query").get("limit").asText());
    }

    @Test
    void eachRefusalIsItsOwnException() {
        TradersPostClient client = plain();

        TradersPostAuthenticationException unauthorized = assertThrows(TradersPostAuthenticationException.class, () -> client.strategies().get(scenario("000000000401")));
        assertEquals(401, unauthorized.getStatus());

        TradersPostPaymentRequiredException paymentRequired = assertThrows(TradersPostPaymentRequiredException.class, () -> client.strategies().get(scenario("000000000402")));
        assertEquals(402, paymentRequired.getStatus());

        TradersPostPermissionException forbidden = assertThrows(TradersPostPermissionException.class, () -> client.strategies().get(scenario("000000000403")));
        assertEquals(403, forbidden.getStatus());

        TradersPostNotFoundException missing = assertThrows(TradersPostNotFoundException.class, () -> client.strategies().get(scenario("000000000404")));
        assertEquals(404, missing.getStatus());
        assertEquals("not_found", missing.getCode());
        assertEquals("req-404", missing.getRequestId());
        assertEquals("The mock answers 404 for /v1/strategies/00000000-0000-0000-0000-000000000404.", missing.getMessage());
        assertEquals("Not Found", missing.getProblem().getTitle());
        assertTrue(missing.getHeaders().containsKey("x-request-id"));

        TradersPostConflictException conflict = assertThrows(TradersPostConflictException.class, () -> client.strategies().get(scenario("000000000409")));
        assertEquals(409, conflict.getStatus());

        TradersPostException refused = assertThrows(TradersPostServerException.class, () -> client.strategies().get(scenario("000000000500")));
        assertEquals(500, refused.getStatus());
        assertFalse(refused.isRetryable());
    }

    @Test
    void aValidationFailureListsTheFields() {
        TradersPostValidationException error = assertThrows(TradersPostValidationException.class, () -> plain().strategies().enable(scenario("000000000422")).execute());

        assertEquals(422, error.getStatus());
        assertEquals(1, error.getErrors().size());
        assertEquals("quantity", error.getErrors().get(0).getField());
        assertEquals("Must be a decimal sent as a string.", error.getErrors().get(0).getMessage());
    }

    @Test
    void aRateLimitSaysHowLongToWait() {
        TradersPostRateLimitException error = assertThrows(TradersPostRateLimitException.class, () -> plain().strategies().get(scenario("000000000429")));

        assertEquals(429, error.getStatus());
        assertEquals(java.util.Optional.of(Duration.ofSeconds(1)), error.getRetryAfter());
        assertTrue(error.isRetryable());
    }

    @Test
    void aServerFailureIsThrownAtOnceAndNotRetried() throws Exception {
        TradersPostServerException error = assertThrows(TradersPostServerException.class, () -> client(TOKEN).strategies().get(scenario("000000000502")));

        assertEquals(502, error.getStatus());
        assertTrue(error.isRetryable(), "advice: a read may be repeated");
        assertEquals(1, get("/__requests").size());
    }

    @Test
    void aWriteAfterA503IsNotRetriedAndTheCallerRepeatsItWithTheSameKey() throws Exception {
        TradersPostServerException error = assertThrows(TradersPostServerException.class, () -> client(TOKEN).strategies().enable(scenario("00000000f503")).execute());
        assertEquals(503, error.getStatus());
        assertTrue(error.isRetryable());
        assertTrue(error.getRetryAfter().isPresent());

        var enabled = client(TOKEN).strategies().enable(scenario("00000000f503")).idempotencyKey(error.getIdempotencyKey().get()).execute();

        assertEquals(Boolean.TRUE, enabled.getEnabled());
        JsonNode seen = get("/__requests");
        assertEquals(2, seen.size());
        assertEquals(error.getIdempotencyKey().get(), seen.get(0).get("headers").get("idempotency-key").asText());
        assertEquals(error.getIdempotencyKey().get(), seen.get(1).get("headers").get("idempotency-key").asText());
    }

    @Test
    void aWriteAfterABare502IsNotRetryable() throws Exception {
        TradersPostServerException error = assertThrows(TradersPostServerException.class, () -> client(TOKEN).strategies().enable(scenario("000000000502")).execute());

        assertFalse(error.isRetryable());
        assertEquals(1, get("/__requests").size());
    }

    @Test
    void aRateLimitedWriteIsThrownAtOnceWithoutWaiting() throws Exception {
        TradersPostRateLimitException error = assertThrows(TradersPostRateLimitException.class, () -> client(TOKEN).strategies().enable(scenario("00000000f429")).execute());

        assertEquals(java.util.Optional.of(Duration.ofSeconds(1)), error.getRetryAfter());
        assertEquals(1, get("/__requests").size(), "Retry-After is the caller's to wait: the call was sent once and not again");
    }

    @Test
    void aRefusalOtherThan429IsNeverRetried() throws Exception {
        assertThrows(TradersPostNotFoundException.class, () -> client(TOKEN).strategies().get(scenario("000000000404")));

        assertEquals(1, get("/__requests").size());
    }

    @Test
    void theTokenIsRequiredWhenTheClientIsBuilt() {
        assertThrows(TradersPostConfigurationException.class, () -> TradersPostClient.builder().token("  ").build());
        Assumptions.assumeTrue(System.getenv(TradersPostClient.TOKEN_ENVIRONMENT_VARIABLE) == null);
        TradersPostConfigurationException error = assertThrows(TradersPostConfigurationException.class, () -> TradersPostClient.builder().build());
        assertTrue(error.getMessage().contains("TRADERSPOST_TOKEN"));
    }

    @Test
    void anHttpClientOfYoursIsUsed() throws Exception {
        FakeHttpClient fake = new FakeHttpClient().answer(200, "{\"id\":\"9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26\",\"name\":\"Fake\"}");

        var account = TradersPostClient.builder().token(TOKEN).baseUrl(baseUrl).httpClient(fake).build().account().get();

        assertEquals("Fake", account.getName());
        assertEquals(1, fake.requests.size());
        assertEquals(0, get("/__requests").size(), "nothing reached the mock: the fake answered");
    }

    @Test
    void aClientThatCannotConnectThrowsTheConnectionException() {
        TradersPostClient client = TradersPostClient.builder().token(TOKEN).baseUrl("http://127.0.0.1:1").timeout(Duration.ofSeconds(2)).build();

        TradersPostConnectionException error = assertThrows(TradersPostConnectionException.class, () -> client.account().get());

        assertEquals(0, error.getStatus());
        assertNull(error.getCode());
        assertNotNull(error.getCause());
        assertTrue(error.isRetryable());
        assertInstanceOf(IOException.class, error.getCause());
    }

    @Test
    void aStrategySettingSetToNullIsSentAsNullAndOneNeverSetIsLeftOut() throws Exception {
        var changes = new CreateStrategyInput().name("s").quantityCalculationMethod(QuantityCalculationMethod.AMOUNT_PER_POSITION).amountPerPosition("1000")
            .quantity((String) null).takeProfitValueType(null).tickers(null);

        client(TOKEN).strategies().create(changes).idempotencyKey("key-1").execute();
        client(TOKEN).strategies().create(changes).idempotencyKey("key-1").execute();
        client(TOKEN).strategies().create(new CreateStrategyInput().name("s").amountPerPosition("1000")).execute();

        JsonNode seen = get("/__requests");
        assertEquals(MAPPER.readTree("{\"name\":\"s\",\"quantity_calculation_method\":\"amount_per_position\",\"amount_per_position\":\"1000\",\"quantity\":null,"
            + "\"take_profit_value_type\":null,\"tickers\":null}"), MAPPER.readTree(seen.get(0).get("body").asText()));
        assertEquals(seen.get(0).get("body").asText(), seen.get(1).get("body").asText(), "a repeat under one key is the same bytes");
        assertEquals(MAPPER.readTree("{\"name\":\"s\",\"amount_per_position\":\"1000\"}"), MAPPER.readTree(seen.get(2).get("body").asText()));
    }

    @Test
    void anOrderMemberSetToNullIsSentAsTheSameBytesAsOneNeverSet() throws Exception {
        String account = "8f0c2b6e-4a1d-4f7e-9c35-2d1e7a9b0c11";
        var order = new CreateOrderInput().symbol("AAPL").side(OrderSide.BUY).orderType(OrderType.MARKET).quantity("1");
        var withNulls = new CreateOrderInput().symbol("AAPL").side(OrderSide.BUY).orderType(OrderType.MARKET).quantity("1")
            .limitPrice((String) null).timeInForce(null).takeProfit(null).stopLoss(new StopLossLegInput().stopPrice("1").limitPrice((String) null));
        order.stopLoss(new StopLossLegInput().stopPrice("1"));

        client(TOKEN).orders().create(account, order).idempotencyKey("key-1").execute();
        client(TOKEN).orders().create(account, withNulls).idempotencyKey("key-1").execute();

        JsonNode seen = get("/__requests");
        assertFalse(seen.get(1).get("body").asText().contains("null"), seen.get(1).get("body").asText());
        assertEquals(seen.get(0).get("body").asText(), seen.get(1).get("body").asText());
    }
}
