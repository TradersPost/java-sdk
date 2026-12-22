package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.OAuth;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConfigurationException;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostOAuthException;
import io.traderspost.model.CreateOrderInput;
import io.traderspost.model.CreateStrategyInput;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** The token provider, the outcome the server says is unknown, and the request id of an OAuth refusal. */
class SdkFixesTest {
    private static final String ACCOUNT = "00000000-0000-4000-8000-000000000001";
    private static final String UNKNOWN = "{\"code\":\"x\",\"detail\":\"d\",\"outcome_unknown\": true}";

    private static TradersPostClient.Builder builder(FakeHttpClient http) {
        return TradersPostClient.builder().baseUrl("http://localhost").httpClient(http);
    }

    private static TradersPostException thrown(Runnable call) {
        return assertThrows(TradersPostException.class, call::run);
    }

    private static String printed(Throwable error) {
        StringWriter out = new StringWriter();
        error.printStackTrace(new PrintWriter(out));
        return out.toString();
    }

    @Test
    void theTokenProviderIsAskedBeforeEveryRequestAndNothingIsCached() {
        FakeHttpClient http = new FakeHttpClient().answer(500, "{}");
        AtomicInteger calls = new AtomicInteger();
        TradersPostClient client = builder(http).tokenProvider(() -> " token-" + calls.incrementAndGet() + "\n").build();

        thrown(() -> client.account().get());
        thrown(() -> client.account().get());

        assertEquals("Bearer token-1", http.requests.get(0).headers().firstValue("Authorization").orElse(""));
        assertEquals("Bearer token-2", http.requests.get(1).headers().firstValue("Authorization").orElse(""));
    }

    @Test
    void aTokenAndAProviderTogetherAreRefused() {
        assertThrows(TradersPostConfigurationException.class, () -> builder(new FakeHttpClient()).token("t").tokenProvider(() -> "t").build());
    }

    @Test
    void theEnvironmentsTokenGivesWayToAProvider() {
        TradersPostClient.fromEnvironment().tokenProvider(() -> "t").build();
    }

    @Test
    void aProviderThatFailsOrAnswersNothingFailsTheWriteBeforeAnythingIsSent() {
        IllegalStateException cause = new IllegalStateException("the store is locked");
        Supplier<String> failing = () -> {
            throw cause;
        };
        for (Supplier<String> provider : java.util.Arrays.<Supplier<String>>asList(failing, () -> null, () -> "  ", () -> "secret\u0001value")) {
            FakeHttpClient http = new FakeHttpClient().answer(200, "{}");
            TradersPostClient client = builder(http).tokenProvider(provider).build();

            TradersPostException error = thrown(() -> client.strategies().create(new CreateStrategyInput()).execute());

            assertEquals(TradersPostConfigurationException.class, error.getClass());
            assertFalse(error.isOutcomeUnknown());
            assertTrue(http.requests.isEmpty());
            assertFalse(printed(error).contains("secret"));
        }
        TradersPostException error = thrown(() -> builder(new FakeHttpClient()).tokenProvider(failing).build().account().get());
        assertSame(cause, error.getCause());
    }

    @Test
    void theServerSayingTheOutcomeIsUnknownMakesItSoOnAnyStatus() {
        for (int status : new int[] {400, 409, 422, 429, 500, 503}) {
            TradersPostClient client = builder(new FakeHttpClient().answer(status, UNKNOWN)).token("t").build();

            TradersPostException error = thrown(() -> client.strategies().create(new CreateStrategyInput()).execute());

            assertTrue(error.isOutcomeUnknown(), "status " + status);
            assertFalse(error.isRetryable(), "never both, status " + status);
        }
        TradersPostClient client = builder(new FakeHttpClient().answer(422, UNKNOWN)).token("t").build();
        assertFalse(thrown(() -> client.account().get()).isOutcomeUnknown(), "a read changes nothing");
    }

    @Test
    void aPreviewIsNeverOutcomeUnknown() {
        for (FakeHttpClient http : new FakeHttpClient[] {new FakeHttpClient().answer(500, UNKNOWN), new FakeHttpClient().answer(504, "{}"), new FakeHttpClient().fail(new IOException("reset"))}) {
            TradersPostClient client = builder(http).token("t").build();

            TradersPostException error = thrown(() -> client.orders().previewCreate(ACCOUNT, new CreateOrderInput()).execute());

            assertFalse(error.isOutcomeUnknown());
        }
    }

    @Test
    void aMemberOfAnOrderSetToNullIsSentLikeOneLeftOut() {
        FakeHttpClient http = new FakeHttpClient().answer(500, "{}").answer(500, "{}");
        TradersPostClient client = builder(http).token("t").build();

        thrown(() -> client.orders().create(ACCOUNT, new CreateOrderInput().symbol("AAPL")).execute());
        thrown(() -> client.orders().create(ACCOUNT, new CreateOrderInput().symbol("AAPL").limitPrice((String) null)).execute());

        // The publisher knows the length of what it sends: the same bytes are the same length.
        assertEquals(http.requests.get(0).bodyPublisher().orElseThrow().contentLength(), http.requests.get(1).bodyPublisher().orElseThrow().contentLength());
    }

    @Test
    void anOAuthRefusalCarriesTheRequestId() {
        FakeHttpClient http = new FakeHttpClient().answer(400, "{\"error\":\"invalid_grant\"}", "X-Request-Id", "req-42");
        OAuth oauth = OAuth.builder().baseUrl("http://localhost").clientId("c").httpClient(http).build();

        TradersPostOAuthException error = assertThrows(TradersPostOAuthException.class, () -> oauth.refresh("spent"));

        assertEquals("req-42", error.getRequestId());
    }

    @Test
    void aWriteAnsweredIdempotencyInProgressHasAnUnknownOutcomeAndNamesItsKey() {
        String body = "{\"code\":\"idempotency_in_progress\",\"detail\":\"d\"}";

        for (String[] headers : new String[][] {{"Retry-After", "1"}, {}}) {
            TradersPostClient client = builder(new FakeHttpClient().answer(409, body, headers).answer(409, body, headers).answer(409, body, headers)).token("t").build();

            TradersPostException write = thrown(() -> client.strategies().enable("s").idempotencyKey("key-123").execute());

            assertTrue(write.isOutcomeUnknown());
            assertFalse(write.isRetryable());
            assertEquals("key-123", write.getIdempotencyKey().orElse(""));
            assertFalse(thrown(() -> client.strategies().previewEnable("s").execute()).isOutcomeUnknown());
            assertFalse(thrown(() -> client.strategies().get("s")).isOutcomeUnknown());
        }

        TradersPostClient conflict = builder(new FakeHttpClient().answer(409, "{\"code\":\"conflict\"}")).token("t").build();

        assertFalse(thrown(() -> conflict.strategies().enable("s").execute()).isOutcomeUnknown());
    }
}
