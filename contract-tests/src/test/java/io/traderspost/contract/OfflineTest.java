package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.traderspost.StrategiesListRequest;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConnectionException;
import io.traderspost.TradersPostConflictException;
import io.traderspost.TradersPostConfigurationException;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostInvalidArgumentException;
import io.traderspost.TradersPostServerException;
import io.traderspost.Response;
import io.traderspost.TradersPostTimeoutException;
import io.traderspost.model.CreateOrderInput;
import io.traderspost.model.OrderSide;
import io.traderspost.model.OrderType;
import io.traderspost.model.Strategy;
import io.traderspost.model.StrategyList;
import io.traderspost.model.StrategyStyle;
import java.io.IOException;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Tests that need no mock server: the client talks to an {@code HttpClient} the test hands it, as your own tests can. */
class OfflineTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String ACCOUNT = "9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26";
    private static final String CREATED = "{\"dry_run\":false,\"result\":{\"status\":\"submitted\",\"order\":{\"id\":\"ord_8c41\",\"symbol\":\"AAPL\",\"quantity\":\"10\"},\"warnings\":[]},\"preview\":null}";

    private static TradersPostClient client(FakeHttpClient http) {
        return TradersPostClient.builder().token("t").baseUrl("http://localhost").httpClient(http).build();
    }

    private static CreateOrderInput order() {
        return new CreateOrderInput().symbol("AAPL").side(OrderSide.BUY).orderType(OrderType.MARKET).quantity("10");
    }

    @Test
    void anOrderIsSentWithADecimalStringAndAnIdempotencyKeyAndTheCreatedAnswerIsRead() throws Exception {
        FakeHttpClient http = new FakeHttpClient().answer(201, CREATED);

        var created = client(http).orders().create(ACCOUNT, order()).execute();

        assertEquals("ord_8c41", created.getOrder().getId());
        assertEquals("10", created.getOrder().getQuantity());
        assertEquals(1, http.requests.size());
        assertEquals("POST", http.requests.get(0).method());
        assertEquals("http://localhost/v1/connection-accounts/" + ACCOUNT + "/orders", http.requests.get(0).uri().toString());
        assertTrue(http.requests.get(0).headers().firstValue("Idempotency-Key").isPresent());
        assertEquals("Bearer t", http.requests.get(0).headers().firstValue("Authorization").get());
    }

    @Test
    void anOrderTheApiNeverRepeatsIsNotRetriedAfterA503() {
        FakeHttpClient http = new FakeHttpClient().answer(503, "{}", "Retry-After", "0").answer(201, CREATED);

        assertThrows(TradersPostServerException.class, () -> client(http).orders().create(ACCOUNT, order()).execute());
        assertEquals(1, http.requests.size());
        assertTrue(http.requests.get(0).headers().firstValue("X-TradersPost-Never-Retried").isEmpty());
    }

    @Test
    void executeWithResponseGivesTheStatusAndTheHeaders() {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"data\":[{\"name\":\"Momentum\"}]}", "X-Request-Id", "req_1", "Idempotent-Replayed", "true");

        Response<StrategyList> answer = client(http).strategies().list().executeWithResponse();

        assertEquals(200, answer.getStatusCode());
        assertEquals("req_1", answer.getRequestId().get());
        assertTrue(answer.isIdempotentReplayed());
        assertEquals("Momentum", answer.getBody().getData().get(0).getName());
    }

    @Test
    void anEnumValueTheSdkDoesNotKnowKeepsItsTextAndIsWrittenBackUnchanged() throws Exception {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"data\":[{\"name\":\"Momentum\",\"style\":\"brand_new\"}]}");

        Strategy strategy = client(http).strategies().list().execute().getData().get(0);

        assertEquals("brand_new", strategy.getStyle().getValue());
        assertTrue(!strategy.getStyle().isKnown());
        assertEquals(StrategyStyle.fromValue("brand_new"), strategy.getStyle());
        assertTrue(new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(strategy).contains("\"style\":\"brand_new\""));
        assertTrue(OrderSide.BUY.isKnown());
        assertSame(OrderSide.BUY, OrderSide.fromValue("buy"));
    }

    @Test
    void aBadBaseUrlIsRefusedWhenTheClientIsBuilt() {
        assertThrows(TradersPostConfigurationException.class, () -> TradersPostClient.builder().token("t").baseUrl("not a url").build());
        assertThrows(TradersPostConfigurationException.class, () -> TradersPostClient.builder().token("t").baseUrl("api.traderspost.io").build());
    }

    @Test
    void aConnectionErrorSaysWhichHost() {
        FakeHttpClient http = new FakeHttpClient().fail(new java.net.ConnectException("refused"));

        TradersPostConnectionException error = assertThrows(TradersPostConnectionException.class, () -> client(http).strategies().list().execute());
        assertTrue(error.getMessage().contains("localhost"), error.getMessage());
    }

    @Test
    void anOptionalBodyThatIsNotSetIsSentAsAnEmptyObject() throws Exception {
        FakeHttpClient http = new FakeHttpClient().answer(201, "{}");

        try {
            client(http).streaming().open().execute();
        } catch (RuntimeException unreadable) {
            // the answer is not a session; the request is what is looked at
        }

        var body = new java.util.ArrayList<byte[]>();
        http.requests.get(0).bodyPublisher().get().subscribe(new java.util.concurrent.Flow.Subscriber<java.nio.ByteBuffer>() {
            public void onSubscribe(java.util.concurrent.Flow.Subscription subscription) {
                subscription.request(Long.MAX_VALUE);
            }

            public void onNext(java.nio.ByteBuffer item) {
                byte[] bytes = new byte[item.remaining()];
                item.get(bytes);
                body.add(bytes);
            }

            public void onError(Throwable throwable) {
            }

            public void onComplete() {
            }
        });
        assertEquals("{}", new String(body.get(0), java.nio.charset.StandardCharsets.UTF_8));
    }

    @Test
    void aKeyThatIsKeptIsNotRetried() {
        FakeHttpClient http = new FakeHttpClient().answer(503, "{\"code\":\"outcome_unknown\"}", "Idempotency-Key-Kept", "true").answer(201, CREATED);

        TradersPostException error = assertThrows(TradersPostException.class, () -> client(http).orders().create(ACCOUNT, order()).execute());

        assertEquals(503, error.getStatus());
        assertEquals(1, http.requests.size(), "the same key would be refused with 409: the caller must read the state first");
    }

    @Test
    void aConflictOnTheReplayIsNotRetried() {
        FakeHttpClient http = new FakeHttpClient().answer(409, "{\"code\":\"idempotency_in_progress\",\"detail\":\"Still running.\"}");

        TradersPostConflictException error = assertThrows(TradersPostConflictException.class, () -> client(http).orders().create(ACCOUNT, order()).execute());

        assertEquals("idempotency_in_progress", error.getCode());
        assertEquals(1, http.requests.size());
    }

    @Test
    void aPreviewOfAnOrderAsksForADryRunAndReadsThePlan() throws Exception {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"dry_run\":true,\"result\":null,\"preview\":{\"warnings\":[\"a reduced quantity\"]}}");

        var plan = client(http).orders().previewCreate(ACCOUNT, order()).execute();

        assertEquals(Arrays.asList("a reduced quantity"), plan.getWarnings());
        assertEquals("dry_run=true", http.requests.get(0).uri().getQuery());
    }

    @Test
    void theBodyOfAnOrderHoldsTheQuantityAsAString() throws Exception {
        String json = new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules().writeValueAsString(order());
        JsonNode body = MAPPER.readTree(json);

        assertTrue(body.get("quantity").isTextual());
        assertEquals("10", body.get("quantity").asText());
    }

    @Test
    void aMissingRequiredArgumentIsATradersPostInvalidArgumentException() {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{}");

        assertThrows(TradersPostInvalidArgumentException.class, () -> client(http).orders().create(ACCOUNT, null).execute());
        assertThrows(TradersPostInvalidArgumentException.class, () -> client(http).strategies().get((String) null));
        assertEquals(0, http.requests.size());
    }

    @Test
    void aWriteIsNeverRetriedAfterABare502OrA503WithoutRetryAfterOrA504() {
        for (int status : new int[] {502, 503, 504}) {
            FakeHttpClient http = new FakeHttpClient().answer(status, "{}").answer(201, CREATED);

            TradersPostException error = assertThrows(TradersPostException.class, () -> client(http).orders().create(ACCOUNT, order()).execute());

            assertEquals(status, error.getStatus());
            assertEquals(1, http.requests.size(), "a write that may have been applied is not sent again after a " + status);
        }
    }

    @Test
    void aWriteIsNotRetriedAfterA503ThatSaysTheOutcomeIsUnknown() {
        FakeHttpClient http = new FakeHttpClient().answer(503, "{\"code\":\"outcome_unknown\", \"outcome_unknown\": true}", "Retry-After", "0").answer(201, CREATED);

        TradersPostException error = assertThrows(TradersPostException.class, () -> client(http).orders().create(ACCOUNT, order()).execute());

        assertEquals(503, error.getStatus());
        assertEquals("outcome_unknown", error.getCode(), "the body is still readable after it was looked at");
        assertEquals(1, http.requests.size());
    }

    @Test
    void aWriteIsNotRetriedAfterA429ButTheCallerCanRepeatItWithTheSameKey() throws Exception {
        FakeHttpClient http = new FakeHttpClient().answer(429, "{}", "Retry-After", "0").answer(201, CREATED);

        TradersPostException error = assertThrows(TradersPostException.class, () -> client(http).orders().create(ACCOUNT, order()).execute());
        assertEquals(1, http.requests.size(), "the SDK never retries");
        assertTrue(error.isRetryable());

        client(http).orders().create(ACCOUNT, order()).idempotencyKey(error.getIdempotencyKey().get()).execute();
        assertEquals(error.getIdempotencyKey().get(), http.requests.get(1).headers().firstValue("Idempotency-Key").get());
    }

    @Test
    void aWriteIsNotRetriedAfterATimeoutWaitingForTheAnswerOrAnotherFailureAfterTheRequestWasSent() {
        for (IOException failure : new IOException[] {new HttpTimeoutException("no answer"), new IOException("reset")}) {
            FakeHttpClient http = new FakeHttpClient().fail(failure).answer(201, CREATED);

            assertThrows(TradersPostException.class, () -> client(http).orders().create(ACCOUNT, order()).execute());

            assertEquals(1, http.requests.size());
        }
    }

    @Test
    void aTimeoutIsATimeoutException() {
        FakeHttpClient http = new FakeHttpClient().fail(new HttpTimeoutException("request timed out"));

        TradersPostTimeoutException error = assertThrows(TradersPostTimeoutException.class, () -> client(http).account().get());

        assertEquals(0, error.getStatus());
    }

    @Test
    void anAnswerThatIsNotAProblemStillThrowsWithTheStatusAlone() {
        FakeHttpClient http = new FakeHttpClient().answer(400, "<html>bad gateway page</html>");

        TradersPostException error = assertThrows(TradersPostException.class, () -> client(http).account().get());

        assertEquals(400, error.getStatus());
        assertNull(error.getCode());
        assertEquals("The API answered HTTP 400.", error.getMessage());
    }

    @Test
    void autoPagingAsksForOnePageOnlyWhenTheLoopNeedsIt() {
        FakeHttpClient http = new FakeHttpClient()
            .answer(200, "{\"data\":[{\"name\":\"A\"},{\"name\":\"B\"}],\"pagination\":{\"limit\":2,\"has_more\":true,\"next_cursor\":\"c2\"}}")
            .answer(200, "{\"data\":[{\"name\":\"C\"}],\"pagination\":{\"limit\":2,\"has_more\":false}}")
            .answer(500, "{}");

        var items = client(http).strategies().list().limit(2).autoPagingIterable().iterator();
        assertEquals(0, http.requests.size(), "building the iterator asks for nothing");

        assertEquals("A", items.next().getName());
        assertEquals(1, http.requests.size());
        assertEquals("B", items.next().getName());
        assertEquals(1, http.requests.size(), "no prefetch of the next page while this one has items, and no request per item");
        assertEquals("C", items.next().getName());
        assertEquals(2, http.requests.size());
        assertFalse(items.hasNext());
        assertEquals(2, http.requests.size(), "the last page ends it without another request");
    }

    @Test
    void theBaseUrlEnvironmentVariableIsIgnored() {
        assertEquals("http://127.0.0.1:1", System.getenv("TRADERSPOST_BASE_URL"), "the test run sets it, to see that the SDK does not read it");
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"name\":\"Fake\"}");

        TradersPostClient.builder().token("t").httpClient(http).build().account().get();

        assertEquals("api.traderspost.io", http.requests.get(0).uri().getHost());
    }

    // The README's "Testing your code": the code under test takes the resource it needs, and a test hands it a mock.

    /** Code of yours: it needs the strategies of an account, not a client. */
    static List<String> enabledNames(TradersPostClient.StrategiesResource strategies) {
        var names = new java.util.ArrayList<String>();
        for (Strategy strategy : strategies.list().owned(true).execute().getData()) {
            names.add(strategy.getName());
        }
        return names;
    }

    @Test
    void codeThatUsesAResourceCanBeTestedWithAMock() {
        var strategies = mock(TradersPostClient.StrategiesResource.class);
        var request = mock(StrategiesListRequest.class);
        when(strategies.list()).thenReturn(request);
        when(request.owned(true)).thenReturn(request);
        when(request.execute()).thenReturn(new StrategyList().data(Arrays.asList(new Strategy().name("Momentum"))));

        assertEquals(Arrays.asList("Momentum"), enabledNames(strategies));
    }

    @Test
    void theClientItselfCanBeMocked() {
        var client = mock(TradersPostClient.class);
        var strategies = mock(TradersPostClient.StrategiesResource.class);
        when(client.strategies()).thenReturn(strategies);

        assertSame(strategies, client.strategies());
    }

    @Test
    void aFakeHttpClientCanStandInForTheNetwork() throws Exception {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"data\":[{\"name\":\"Momentum\"}],\"pagination\":{\"limit\":1,\"has_more\":false}}");
        TradersPostClient client = TradersPostClient.builder().token("test-token").httpClient(http).build();

        assertEquals(Arrays.asList("Momentum"), enabledNames(client.strategies()));
        assertEquals("api.traderspost.io", http.requests.get(0).uri().getHost());
        assertEquals(Duration.ofSeconds(30), http.requests.get(0).timeout().get());
    }
}
