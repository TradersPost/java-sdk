package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.TradersPostApiException;
import io.traderspost.TradersPostAuthenticationException;
import io.traderspost.TradersPostBadRequestException;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConflictException;
import io.traderspost.TradersPostConnectionException;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostNotFoundException;
import io.traderspost.TradersPostPaymentRequiredException;
import io.traderspost.TradersPostPermissionException;
import io.traderspost.TradersPostRateLimitException;
import io.traderspost.TradersPostServerException;
import io.traderspost.TradersPostTimeoutException;
import io.traderspost.TradersPostValidationException;
import io.traderspost.model.CreateStrategyInput;
import java.net.ConnectException;
import java.time.Duration;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/** The tree of errors, and {@code isOutcomeUnknown()} next to {@code isRetryable()}: one matrix covers both. */
class ErrorsTest {
    private static TradersPostClient client(FakeHttpClient http) {
        return TradersPostClient.builder().token("t").baseUrl("http://localhost").httpClient(http).timeout(Duration.ofSeconds(10)).build();
    }

    private static TradersPostClient quick(FakeHttpClient http) {
        return TradersPostClient.builder().token("t").baseUrl("http://localhost").httpClient(http).timeout(Duration.ofMillis(150)).build();
    }

    private static final Consumer<TradersPostClient> READ = client -> client.account().get();
    private static final Consumer<TradersPostClient> WRITE = client -> client.strategies().create(new CreateStrategyInput()).execute();

    private static TradersPostException thrown(Consumer<TradersPostClient> call, FakeHttpClient http) {
        return assertThrows(TradersPostException.class, () -> call.accept(client(http)));
    }

    private static TradersPostException answered(int status) {
        return thrown(READ, new FakeHttpClient().answer(status, "{\"code\":\"x\",\"detail\":\"d\"}"));
    }

    @Test
    void everyStatusIsItsOwnClassAndAnyOtherIsTheApiExceptionItself() {
        assertEquals(TradersPostBadRequestException.class, answered(400).getClass());
        assertEquals(TradersPostAuthenticationException.class, answered(401).getClass());
        assertEquals(TradersPostPaymentRequiredException.class, answered(402).getClass());
        assertEquals(TradersPostPermissionException.class, answered(403).getClass());
        assertEquals(TradersPostNotFoundException.class, answered(404).getClass());
        assertEquals(TradersPostConflictException.class, answered(409).getClass());
        assertEquals(TradersPostValidationException.class, answered(422).getClass());
        assertEquals(TradersPostRateLimitException.class, answered(429).getClass());
        assertEquals(TradersPostServerException.class, answered(500).getClass());
        assertEquals(TradersPostServerException.class, answered(503).getClass());
        for (int other : new int[] {405, 410, 413, 418}) {
            TradersPostException error = answered(other);
            assertEquals(TradersPostApiException.class, error.getClass(), "status " + other + " is not lost");
            assertEquals(other, error.getStatus());
        }
    }

    @Test
    void theClassesFormTheTreeOfTheDesign() {
        for (int status : new int[] {400, 401, 402, 403, 404, 405, 409, 422, 429, 500}) {
            assertInstanceOf(TradersPostApiException.class, answered(status));
        }
        assertFalse(answered(422) instanceof TradersPostBadRequestException, "422 is a sibling of 400, not a kind of it");
        assertFalse(answered(400) instanceof TradersPostValidationException);
        assertEquals(TradersPostApiException.class, answered(422).getClass().getSuperclass());
        assertEquals(TradersPostApiException.class, answered(400).getClass().getSuperclass());

        TradersPostException lost = thrown(READ, new FakeHttpClient().fail(new ConnectException("refused")));
        assertInstanceOf(TradersPostConnectionException.class, lost);
        assertFalse(lost instanceof TradersPostApiException);

        FakeHttpClient stalled = new FakeHttpClient().stalledBody(200, true);
        TradersPostException slow = assertThrows(TradersPostException.class, () -> READ.accept(quick(stalled)));
        assertInstanceOf(TradersPostTimeoutException.class, slow);
        assertFalse(slow instanceof TradersPostApiException);
        assertFalse(slow instanceof TradersPostConnectionException);
        assertNotEquals(null, slow.getCause());
    }

    @Test
    void aStreamSessionAnswerOverOneMebibyteIsCutOffAndNoOtherAnswerIs() {
        String large = "{\"padding\":\"" + "x".repeat(1 << 20) + "\"}";

        TradersPostException cut = thrown(client -> client.streaming().open().execute(), new FakeHttpClient().answer(201, large));

        assertInstanceOf(TradersPostConnectionException.class, cut);
        READ.accept(client(new FakeHttpClient().answer(200, large)));
    }

    @Test
    void aPermissionErrorKeepsTheScopesItNeeds() {
        TradersPostPermissionException error = (TradersPostPermissionException) thrown(READ, new FakeHttpClient()
            .answer(403, "{\"code\":\"insufficient_scope\",\"detail\":\"d\",\"required_scopes\":[\"read:trading\",\"write:config\"]}"));

        assertEquals(java.util.Arrays.asList("read:trading", "write:config"), error.getRequiredScopes());
        assertEquals(java.util.Collections.emptyList(), ((TradersPostPermissionException) answered(403)).getRequiredScopes());
        TradersPostPermissionException gap = (TradersPostPermissionException) thrown(READ, new FakeHttpClient()
            .answer(403, "{\"code\":\"insufficient_scope\",\"detail\":\"d\",\"required_scopes\":[null,\"read:trading\"]}"));
        assertEquals(java.util.Arrays.asList("read:trading"), gap.getRequiredScopes());
    }

    /** What the exception of this one answer says: {retryable, outcomeUnknown}. */
    private static String advice(Consumer<TradersPostClient> call, FakeHttpClient http) {
        TradersPostException error = thrown(call, http);
        assertFalse(error.isRetryable() && error.isOutcomeUnknown(), "never both: " + error);
        return error.isRetryable() + "/" + error.isOutcomeUnknown();
    }

    @Test
    void aWriteSaysItsOutcomeIsUnknownWhereItMayHaveBeenApplied() {
        assertEquals("true/false", advice(WRITE, new FakeHttpClient().answer(429, "{}", "Retry-After", "1")));
        assertEquals("false/true", advice(WRITE, new FakeHttpClient().answer(502, "{}")));
        assertEquals("false/true", advice(WRITE, new FakeHttpClient().answer(503, "{}")));
        assertEquals("false/true", advice(WRITE, new FakeHttpClient().answer(504, "{}")));
        assertEquals("true/false", advice(WRITE, new FakeHttpClient().answer(503, "{}", "Retry-After", "1")));
        assertEquals("false/true", advice(WRITE, new FakeHttpClient().answer(503, "{\"outcome_unknown\": true}", "Retry-After", "1")));
        assertEquals("false/true", advice(WRITE, new FakeHttpClient().answer(503, "{}", "Retry-After", "1", "Idempotency-Key-Kept", "true")));
        assertEquals("false/true", advice(WRITE, new FakeHttpClient().answer(408, "{}")));
    }

    private static final Consumer<TradersPostClient> ORDER = client -> client.orders().create("9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26",
        new io.traderspost.model.CreateOrderInput().symbol("AAPL").side(io.traderspost.model.OrderSide.BUY).orderType(io.traderspost.model.OrderType.MARKET).quantity("10")).execute();

    @Test
    void anOrderWriteIsUnknownAfterAnyFiveHundredOrA408WhateverRetryAfterSays() {
        for (int status : new int[] {500, 502, 503, 504, 408}) {
            assertEquals("false/true", advice(ORDER, new FakeHttpClient().answer(status, "{}")), "status " + status);
            assertEquals("false/true", advice(ORDER, new FakeHttpClient().answer(status, "{}", "Retry-After", "1")), "status " + status + " with Retry-After");
        }
        assertEquals("true/false", advice(ORDER, new FakeHttpClient().answer(429, "{}", "Retry-After", "1")));
        assertEquals("false/false", advice(ORDER, new FakeHttpClient().answer(404, "{}")));
        assertEquals("false/false", advice(WRITE, new FakeHttpClient().answer(500, "{}")), "another write keeps its rule: a 500 is a refusal");
        assertEquals("true/false", advice(WRITE, new FakeHttpClient().answer(503, "{}", "Retry-After", "1")), "another write keeps its rule");
    }

    private static final String ACCOUNT = "9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26";

    /** The six order and position writes (the same set in every SDK) and, as rows that are not, a read of each kind and another write. */
    @Test
    void theSixOrderAndPositionWritesAreTheCallsAtABrokerAndNoOtherCallIs() {
        java.util.Map<String, Consumer<TradersPostClient>> atBroker = new java.util.LinkedHashMap<>();
        atBroker.put("order create", ORDER);
        atBroker.put("order modify", client -> client.orders().modify(ACCOUNT, "ord-1").execute());
        atBroker.put("order cancel", client -> client.orders().cancel(ACCOUNT, "ord-1").execute());
        atBroker.put("cancel all orders", client -> client.orders().cancelAll(ACCOUNT).execute());
        atBroker.put("position close", client -> client.positions().close(ACCOUNT, "AAPL").execute());
        atBroker.put("close all positions", client -> client.positions().closeAll(ACCOUNT).execute());
        java.util.Map<String, Consumer<TradersPostClient>> reads = new java.util.LinkedHashMap<>();
        reads.put("order read", client -> client.orders().get(ACCOUNT, "ord-1").execute());
        reads.put("orders list", client -> client.orders().list(ACCOUNT).execute());
        reads.put("positions read", client -> client.positions().get(ACCOUNT, "AAPL").execute());

        for (int status : new int[] {500, 502, 503, 504, 408}) {
            for (java.util.Map.Entry<String, Consumer<TradersPostClient>> call : atBroker.entrySet()) {
                assertEquals("false/true", advice(call.getValue(), new FakeHttpClient().answer(status, "{}")), call.getKey() + " " + status);
                assertEquals("false/true", advice(call.getValue(), new FakeHttpClient().answer(status, "{}", "Retry-After", "1")), call.getKey() + " " + status + " with Retry-After");
            }
            for (java.util.Map.Entry<String, Consumer<TradersPostClient>> call : reads.entrySet()) {
                assertFalse(thrown(call.getValue(), new FakeHttpClient().answer(status, "{}")).isOutcomeUnknown(), call.getKey() + " " + status);
            }
        }
        for (java.util.Map.Entry<String, Consumer<TradersPostClient>> call : atBroker.entrySet()) {
            assertEquals("true/false", advice(call.getValue(), new FakeHttpClient().answer(429, "{}", "Retry-After", "1")), call.getKey() + " 429");
        }
    }

    @Test
    void anAnswerThatSaysNoUnknownOutcomeIsNeverFlaggedForOther4xxOr500() {
        for (int status : new int[] {400, 401, 402, 403, 404, 409, 422, 500}) {
            // Every 409 the API documents has a code: one without a code may be the key in progress.
            String body = status == 409 ? "{\"code\":\"order_refused\"}" : "{}";
            assertEquals("false/false", advice(WRITE, new FakeHttpClient().answer(status, body)), "status " + status);
        }
    }

    @Test
    void aReadNeverHasAnUnknownOutcome() {
        for (int status : new int[] {408, 429, 500, 502, 503, 504}) {
            assertFalse(thrown(READ, new FakeHttpClient().answer(status, "{}")).isOutcomeUnknown(), "status " + status);
        }
        assertFalse(thrown(READ, new FakeHttpClient().fail(new java.io.IOException("reset"))).isOutcomeUnknown());
        assertFalse(assertThrows(TradersPostException.class, () -> READ.accept(quick(new FakeHttpClient().stalledBody(200, true)))).isOutcomeUnknown());
    }

    @Test
    void aWriteThatLostItsConnectionOrTimedOutAfterTheRequestWasSentIsUnknown() {
        assertEquals("false/true", advice(WRITE, new FakeHttpClient().fail(new java.io.IOException("reset"))));
        assertEquals("false/true", advice(WRITE, new FakeHttpClient().fail(new java.net.http.HttpTimeoutException("slow"))));

        TradersPostException stalled = assertThrows(TradersPostException.class, () -> WRITE.accept(quick(new FakeHttpClient().stalledBody(201, true))));
        assertTrue(stalled.isOutcomeUnknown());
        assertFalse(stalled.isRetryable());
        assertTrue(stalled.getIdempotencyKey().isPresent(), "the key to repeat it with is kept");
    }

    @Test
    void onlyTheSdksOwnClientSaysAWriteWasNotSent() throws Exception {
        // A client of the caller may have repeated it: how its last attempt failed says nothing of the earlier ones.
        assertEquals("false/true", advice(WRITE, new FakeHttpClient().fail(new ConnectException("refused"))));
        assertEquals("false/true", advice(WRITE, new FakeHttpClient().fail(new javax.net.ssl.SSLHandshakeException("handshake"))));

        int port;
        try (java.net.ServerSocket closed = new java.net.ServerSocket(0)) {
            port = closed.getLocalPort();
        }
        TradersPostClient own = TradersPostClient.builder().token("t").baseUrl("http://127.0.0.1:" + port).build();
        TradersPostException refused = assertThrows(TradersPostException.class, () -> WRITE.accept(own));
        assertTrue(refused.isRetryable());
        assertFalse(refused.isOutcomeUnknown());
    }
}
