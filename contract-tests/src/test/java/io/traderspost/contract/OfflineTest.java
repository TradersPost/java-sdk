package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConnectionException;
import io.traderspost.TradersPostConflictException;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostServerException;
import io.traderspost.Response;
import io.traderspost.TradersPostTimeoutException;
import io.traderspost.model.CreateOrderInput;
import io.traderspost.model.OrderSide;
import io.traderspost.model.OrderTypeValue;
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

    private static TradersPostClient client(FakeHttpClient http, int retries) {
        return TradersPostClient.builder().token("t").baseUrl("http://localhost").httpClient(http).maxRetries(retries).build();
    }

    private static CreateOrderInput order() {
        return new CreateOrderInput().symbol("AAPL").side(OrderSide.BUY).orderType(OrderTypeValue.MARKET).quantity("10");
    }

    @Test
    void anOrderIsSentWithADecimalStringAndAnIdempotencyKeyAndTheCreatedAnswerIsRead() throws Exception {
        FakeHttpClient http = new FakeHttpClient().answer(201, CREATED);

        var created = client(http, 2).orders().create(ACCOUNT, order()).execute();

        assertEquals("ord_8c41", created.getOrder().getId());
        assertEquals("10", created.getOrder().getQuantity());
        assertEquals(1, http.requests.size());
        assertEquals("POST", http.requests.get(0).method());
        assertEquals("http://localhost/v1/connection-accounts/" + ACCOUNT + "/orders", http.requests.get(0).uri().toString());
        assertTrue(http.requests.get(0).headers().firstValue("Idempotency-Key").isPresent());
        assertEquals("Bearer t", http.requests.get(0).headers().firstValue("Authorization").get());
    }

    @Test
    void aRateLimitedOrderIsRetriedWithTheSameKeyAndPlacedOnce() throws Exception {
        FakeHttpClient http = new FakeHttpClient().answer(429, "{}", "Retry-After", "0").answer(201, CREATED);

        client(http, 2).orders().create(ACCOUNT, order()).execute();

        assertEquals(2, http.requests.size());
        assertEquals(http.requests.get(0).headers().firstValue("Idempotency-Key").get(), http.requests.get(1).headers().firstValue("Idempotency-Key").get());
    }

    @Test
    void anOrderTheApiNeverRepeatsIsNotRetriedAfterA503() {
        FakeHttpClient http = new FakeHttpClient().answer(503, "{}", "Retry-After", "0").answer(201, CREATED);

        assertThrows(TradersPostServerException.class, () -> client(http, 2).orders().create(ACCOUNT, order()).execute());
        assertEquals(1, http.requests.size());
        assertTrue(http.requests.get(0).headers().firstValue("X-TradersPost-Never-Retried").isEmpty());
    }

    @Test
    void executeWithResponseGivesTheStatusAndTheHeaders() {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"data\":[{\"name\":\"Momentum\"}]}", "X-Request-Id", "req_1", "Idempotent-Replayed", "true");

        Response<StrategyList> answer = client(http, 0).strategies().list().executeWithResponse();

        assertEquals(200, answer.getStatusCode());
        assertEquals("req_1", answer.getRequestId().get());
        assertTrue(answer.isIdempotentReplayed());
        assertEquals("Momentum", answer.getBody().getData().get(0).getName());
    }

    @Test
    void anEnumValueTheSdkDoesNotKnowKeepsItsTextAndIsWrittenBackUnchanged() throws Exception {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"data\":[{\"name\":\"Momentum\",\"style\":\"brand_new\"}]}");

        Strategy strategy = client(http, 0).strategies().list().execute().getData().get(0);

        assertEquals("brand_new", strategy.getStyle().getValue());
        assertTrue(!strategy.getStyle().isKnown());
        assertEquals(StrategyStyle.fromValue("brand_new"), strategy.getStyle());
        assertTrue(new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(strategy).contains("\"style\":\"brand_new\""));
        assertTrue(OrderSide.BUY.isKnown());
        assertSame(OrderSide.BUY, OrderSide.fromValue("buy"));
    }

    @Test
    void aBadBaseUrlIsRefusedWhenTheClientIsBuilt() {
        assertThrows(IllegalArgumentException.class, () -> TradersPostClient.builder().token("t").baseUrl("not a url").build());
        assertThrows(IllegalArgumentException.class, () -> TradersPostClient.builder().token("t").baseUrl("api.traderspost.io").build());
    }

    @Test
    void aConnectionErrorSaysWhichHost() {
        FakeHttpClient http = new FakeHttpClient().fail(new java.net.ConnectException("refused"));

        TradersPostConnectionException error = assertThrows(TradersPostConnectionException.class, () -> client(http, 0).strategies().list().execute());
        assertTrue(error.getMessage().contains("localhost"), error.getMessage());
    }

    @Test
    void anOptionalBodyThatIsNotSetIsSentAsAnEmptyObject() throws Exception {
        FakeHttpClient http = new FakeHttpClient().answer(201, "{}");

        try {
            client(http, 0).streaming().open().execute();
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
    void anOrderIsRetriedAfterAConnectionThatFailedBeforeItWasSentButNotAfterALostOne() {
        FakeHttpClient refused = new FakeHttpClient().fail(new java.net.ConnectException("refused")).answer(201, CREATED);
        client(refused, 2).orders().create(ACCOUNT, order()).execute();
        assertEquals(2, refused.requests.size());
        assertEquals(refused.requests.get(0).headers().firstValue("Idempotency-Key").get(), refused.requests.get(1).headers().firstValue("Idempotency-Key").get());

        FakeHttpClient lost = new FakeHttpClient().fail(new IOException("connection reset")).answer(201, CREATED);
        assertThrows(TradersPostConnectionException.class, () -> client(lost, 2).orders().create(ACCOUNT, order()).execute());
        assertEquals(1, lost.requests.size());
    }

    @Test
    void aKeyThatIsKeptIsNotRetried() {
        FakeHttpClient http = new FakeHttpClient().answer(503, "{\"code\":\"outcome_unknown\"}", "Idempotency-Key-Kept", "true").answer(201, CREATED);

        TradersPostException error = assertThrows(TradersPostException.class, () -> client(http, 2).orders().create(ACCOUNT, order()).execute());

        assertEquals(503, error.getStatus());
        assertEquals(1, http.requests.size(), "the same key would be refused with 409: the caller must read the state first");
    }

    @Test
    void aConflictOnTheReplayIsNotRetried() {
        FakeHttpClient http = new FakeHttpClient().answer(409, "{\"code\":\"idempotency_in_progress\",\"detail\":\"Still running.\"}");

        TradersPostConflictException error = assertThrows(TradersPostConflictException.class, () -> client(http, 2).orders().create(ACCOUNT, order()).execute());

        assertEquals("idempotency_in_progress", error.getCode());
        assertEquals(1, http.requests.size());
    }

    @Test
    void aPreviewOfAnOrderAsksForADryRunAndReadsThePlan() throws Exception {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"dry_run\":true,\"result\":null,\"preview\":{\"warnings\":[\"a reduced quantity\"]}}");

        var plan = client(http, 0).orders().previewCreate(ACCOUNT, order()).execute();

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
    void aMissingRequiredArgumentIsAnIllegalArgumentException() {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{}");

        assertThrows(IllegalArgumentException.class, () -> client(http, 0).orders().create(ACCOUNT, null).execute());
        assertThrows(IllegalArgumentException.class, () -> client(http, 0).strategies().get(null));
        assertEquals(0, http.requests.size());
    }

    @Test
    void aConnectionThatFailedBeforeTheRequestWasSentIsRetriedUnderTheSameKey() throws Exception {
        FakeHttpClient http = new FakeHttpClient().fail(new java.net.ConnectException("refused")).answer(201, CREATED);

        client(http, 2).orders().create(ACCOUNT, order()).execute();

        assertEquals(2, http.requests.size());
        assertEquals(http.requests.get(0).headers().firstValue("Idempotency-Key").get(), http.requests.get(1).headers().firstValue("Idempotency-Key").get());
    }

    @Test
    void aWriteIsNeverRetriedAfterABare502OrA503WithoutRetryAfterOrA504() {
        for (int status : new int[] {502, 503, 504}) {
            FakeHttpClient http = new FakeHttpClient().answer(status, "{}").answer(201, CREATED);

            TradersPostException error = assertThrows(TradersPostException.class, () -> client(http, 2).orders().create(ACCOUNT, order()).execute());

            assertEquals(status, error.getStatus());
            assertEquals(1, http.requests.size(), "a write that may have been applied is not sent again after a " + status);
        }
    }

    @Test
    void aWriteIsNotRetriedAfterA503ThatSaysTheOutcomeIsUnknown() {
        FakeHttpClient http = new FakeHttpClient().answer(503, "{\"code\":\"outcome_unknown\", \"outcome_unknown\": true}", "Retry-After", "0").answer(201, CREATED);

        TradersPostException error = assertThrows(TradersPostException.class, () -> client(http, 2).orders().create(ACCOUNT, order()).execute());

        assertEquals(503, error.getStatus());
        assertEquals("outcome_unknown", error.getCode(), "the body is still readable after it was looked at");
        assertEquals(1, http.requests.size());
    }

    @Test
    void aWriteIsRetriedAfterA429() throws Exception {
        FakeHttpClient http = new FakeHttpClient().answer(429, "{}", "Retry-After", "0").answer(201, CREATED);

        client(http, 2).orders().create(ACCOUNT, order()).execute();

        assertEquals(2, http.requests.size());
    }

    @Test
    void aWriteIsNotRetriedAfterATimeoutWaitingForTheAnswerOrAnotherFailureAfterTheRequestWasSent() {
        for (IOException failure : new IOException[] {new HttpTimeoutException("no answer"), new IOException("reset")}) {
            FakeHttpClient http = new FakeHttpClient().fail(failure).answer(201, CREATED);

            assertThrows(TradersPostConnectionException.class, () -> client(http, 2).orders().create(ACCOUNT, order()).execute());

            assertEquals(1, http.requests.size());
        }
    }

    @Test
    void aReadIsRetriedAfter502503And504AndAfterAnyConnectionFailure() throws Exception {
        for (int status : new int[] {502, 503, 504}) {
            FakeHttpClient http = new FakeHttpClient().answer(status, "{}").answer(200, "{\"name\":\"Fake\"}");

            assertEquals("Fake", client(http, 2).account().get().getName());
            assertEquals(2, http.requests.size());
        }
        FakeHttpClient http = new FakeHttpClient().fail(new IOException("reset")).fail(new HttpTimeoutException("slow")).answer(200, "{\"name\":\"Fake\"}");

        assertEquals("Fake", client(http, 2).account().get().getName());
        assertEquals(3, http.requests.size());
    }

    @Test
    void aTimeoutIsATimeoutException() {
        FakeHttpClient http = new FakeHttpClient().fail(new HttpTimeoutException("request timed out"));

        TradersPostTimeoutException error = assertThrows(TradersPostTimeoutException.class, () -> client(http, 0).account().get());

        assertTrue(error instanceof TradersPostConnectionException);
        assertEquals(0, error.getStatus());
    }

    @Test
    void anAnswerThatIsNotAProblemStillThrowsWithTheStatusAlone() {
        FakeHttpClient http = new FakeHttpClient().answer(400, "<html>bad gateway page</html>");

        TradersPostException error = assertThrows(TradersPostException.class, () -> client(http, 0).account().get());

        assertEquals(400, error.getStatus());
        assertNull(error.getCode());
        assertEquals("The API answered HTTP 400.", error.getMessage());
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
        var request = mock(TradersPostClient.StrategiesResource.ListRequest.class);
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
