package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.traderspost.Scope;
import io.traderspost.AuthorizationRequest;
import io.traderspost.TradersPostConnectionException;
import io.traderspost.OAuth;
import io.traderspost.TradersPostApiException;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConfigurationException;
import io.traderspost.RequestOptions;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostInvalidArgumentException;
import io.traderspost.TradersPostOAuthException;
import io.traderspost.TradersPostServerException;
import io.traderspost.model.CreateOrderInput;
import io.traderspost.model.CreateStrategyInput;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** The token provider, the outcome the server says is unknown, and the request id of an OAuth refusal. */
@Isolated("reads what the SDK logs, from a logger all tests share")
class SdkFixesTest {
    private static final String ACCOUNT = "00000000-0000-4000-8000-000000000001";
    private static final String UNKNOWN = "{\"code\":\"x\",\"detail\":\"d\",\"outcome_unknown\": true}";

    private static TradersPostClient.Builder builder(FakeHttpClient http) {
        return TradersPostClient.builder().baseUrl("http://localhost").httpClient(http);
    }

    private static TradersPostException thrown(Runnable call) {
        return assertThrows(TradersPostException.class, call::run);
    }

    private static String sentBody(FakeHttpClient http, int request) {
        java.net.http.HttpResponse.BodySubscriber<String> text = java.net.http.HttpResponse.BodySubscribers.ofString(java.nio.charset.StandardCharsets.UTF_8);
        http.requests.get(request).bodyPublisher().orElseThrow().subscribe(new java.util.concurrent.Flow.Subscriber<java.nio.ByteBuffer>() {
            @Override
            public void onSubscribe(java.util.concurrent.Flow.Subscription subscription) {
                text.onSubscribe(subscription);
            }

            @Override
            public void onNext(java.nio.ByteBuffer item) {
                text.onNext(java.util.List.of(item));
            }

            @Override
            public void onError(Throwable error) {
                text.onError(error);
            }

            @Override
            public void onComplete() {
                text.onComplete();
            }
        });
        return text.getBody().toCompletableFuture().join();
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

    @Test
    void aKeptKeyMakesTheWriteUnknownAndNotRetryableOnAnyStatus() {
        for (int status : new int[] {400, 422, 429, 500, 503}) {
            TradersPostClient client = builder(new FakeHttpClient().answer(status, "{}", "Idempotency-Key-Kept", "true", "Retry-After", "1")).token("t").build();

            TradersPostException write = thrown(() -> client.strategies().create(new CreateStrategyInput()).execute());

            assertTrue(write.isOutcomeUnknown(), "status " + status);
            assertFalse(write.isRetryable(), "status " + status);
            assertFalse(thrown(() -> client.account().get()).isOutcomeUnknown(), "a read, status " + status);
        }
    }

    @Test
    void aClientThatFollowsRedirectsIsRefused() {
        java.net.http.HttpClient following = java.net.http.HttpClient.newBuilder().followRedirects(java.net.http.HttpClient.Redirect.NORMAL).build();

        assertThrows(TradersPostConfigurationException.class, () -> TradersPostClient.builder().token("t").httpClient(following).build());
    }

    @Test
    void aRedirectIsAnErrorAndNothingIsSentToTheOtherAddress() {
        FakeHttpClient http = new FakeHttpClient().answer(307, "", "Location", "https://elsewhere.invalid/");
        TradersPostClient client = builder(http).token("t").build();

        assertThrows(TradersPostException.class, () -> client.orders().create(ACCOUNT, new CreateOrderInput()).execute());

        assertEquals(1, http.requests.size());
    }

    @Test
    void anEmptyOrDotPathIdIsRefusedAndNothingIsSent() {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{}");
        TradersPostClient client = builder(http).token("t").build();

        for (String id : new String[] {"", ".", "..", null}) {
            assertThrows(TradersPostInvalidArgumentException.class, () -> client.strategies().get(id), "get " + id);
            assertThrows(TradersPostInvalidArgumentException.class, () -> client.strategies().enable(id).execute(), "enable " + id);
        }
        assertThrows(TradersPostInvalidArgumentException.class, () -> client.strategies().get((java.util.UUID) null));

        assertTrue(http.requests.isEmpty());
    }

    @Test
    void anAnswerThatIsNotJsonIsTheSdksErrorAndAWriteIsUnknown() {
        for (String body : new String[] {"<html></html>", "", "null", "[]"}) {
            TradersPostClient client = builder(new FakeHttpClient().answer(200, body)).token("t").build();

            TradersPostException read = thrown(() -> client.account().get());
            TradersPostException write = thrown(() -> client.strategies().create(new CreateStrategyInput()).execute());

            assertFalse(read.isOutcomeUnknown(), body);
            assertTrue(write.isOutcomeUnknown(), body);
            assertFalse(write.isRetryable(), body);
        }
    }

    @Test
    void anEmptyIdempotencyKeyIsReplacedByARandomOne() {
        FakeHttpClient http = new FakeHttpClient().answer(500, "{}");
        TradersPostClient client = builder(http).token("t").build();

        thrown(() -> client.strategies().enable("s").idempotencyKey("").execute());
        thrown(() -> client.strategies().enable("s").execute(RequestOptions.builder().idempotencyKey(" ").build()));

        for (java.net.http.HttpRequest request : http.requests) {
            assertEquals(1, request.headers().allValues("Idempotency-Key").size());
            java.util.UUID.fromString(request.headers().firstValue("Idempotency-Key").orElse(""));
        }
    }

    @Test
    void aTimeoutTooLongToAddDoesNotOverflow() {
        java.time.Duration forever = java.time.temporal.ChronoUnit.FOREVER.getDuration();
        FakeHttpClient http = new FakeHttpClient().answer(500, "{}");
        TradersPostClient client = builder(http).token("t").timeout(forever).build();

        assertEquals(TradersPostServerException.class, thrown(() -> client.account().get()).getClass());
        assertEquals(TradersPostServerException.class, thrown(() -> client.strategies().get("s", RequestOptions.withTimeout(forever))).getClass());
    }

    @Test
    void anOnResponseThatThrowsAfterAWriteLeavesItsKeyAndTheUnknownOutcome() {
        FakeHttpClient http = new FakeHttpClient().answer(201, "{}", "X-Request-Id", "req_9");
        TradersPostClient client = builder(http).token("t").build();
        IllegalStateException thrownByCallback = new IllegalStateException("the log is full");

        IllegalStateException caught = assertThrows(IllegalStateException.class, () -> client.strategies().create(new CreateStrategyInput())
            .execute(RequestOptions.builder().onResponse(answer -> {
                throw thrownByCallback;
            }).build()));

        assertSame(thrownByCallback, caught);
        assertEquals(1, caught.getSuppressed().length);
        TradersPostException note = (TradersPostException) caught.getSuppressed()[0];
        assertTrue(note.isOutcomeUnknown());
        assertEquals("req_9", note.getRequestId());
        assertEquals(http.requests.get(0).headers().firstValue("Idempotency-Key").get(), note.getIdempotencyKey().get());
    }

    @Test
    void aWriteOnAThreadAlreadyInterruptedSendsNothingAndItsOutcomeIsNotUnknown() {
        FakeHttpClient http = new FakeHttpClient().answer(201, "{}");
        TradersPostClient client = builder(http).token("t").build();

        Thread.currentThread().interrupt();
        TradersPostConnectionException caught;
        boolean stillInterrupted;
        try {
            caught = assertThrows(TradersPostConnectionException.class, () -> client.strategies().create(new CreateStrategyInput()).execute());
        } finally {
            stillInterrupted = Thread.interrupted();
        }

        assertTrue(stillInterrupted, "the interrupt is left for the caller");
        assertEquals(0, http.requests.size());
        assertFalse(caught.isOutcomeUnknown(), "nothing was sent");
    }

    @Test
    void anOnResponseThatThrowsOnAnErrorStatusCarriesTheApiErrorOfAWriteAndOfARead() {
        String problem = "{\"code\":\"strategy_locked\",\"title\":\"Locked\",\"detail\":\"It is locked.\",\"request_id\":\"req_9\",\"status\":422}";
        for (boolean write : new boolean[] {true, false}) {
            FakeHttpClient http = new FakeHttpClient().answer(422, problem);
            TradersPostClient client = builder(http).token("t").build();
            RequestOptions options = RequestOptions.builder().onResponse(answer -> {
                throw new IllegalStateException("the log is full");
            }).build();

            IllegalStateException caught = assertThrows(IllegalStateException.class, () -> {
                if (write) {
                    client.strategies().create(new CreateStrategyInput()).execute(options);
                } else {
                    client.account().get(options);
                }
            });

            assertEquals(1, caught.getSuppressed().length);
            TradersPostApiException refusal = (TradersPostApiException) caught.getSuppressed()[0];
            assertEquals(422, refusal.getStatus());
            assertEquals("strategy_locked", refusal.getCode());
            assertEquals("req_9", refusal.getRequestId());
            assertEquals("It is locked.", refusal.getProblem().getDetail());
            assertFalse(refusal.isOutcomeUnknown());
            assertEquals(http.requests.get(0).headers().firstValue("Idempotency-Key"), refusal.getIdempotencyKey());
        }
    }

    @Test
    void a2xxOfTheWrongShapeKeepsTheStatusTheHeadersAndTheRequestId() {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"name\":{\"not\":\"text\"}}", "X-Request-Id", "req_9");

        TradersPostApiException error = assertThrows(TradersPostApiException.class, () -> builder(http).token("t").build().account().get());

        assertEquals("invalid_response", error.getCode());
        assertEquals("req_9", error.getRequestId());
        assertEquals(java.util.List.of("req_9"), error.getHeaders().get("X-Request-Id"));
    }

    @Test
    void aClientThatFailsAWriteWithAnyExceptionLeavesAnUnknownOutcomeAndItsKey() {
        TradersPostException own = thrown(() -> builder(new FakeHttpClient().answer(500, "{}")).token("t").build().account().get());
        for (RuntimeException raised : new RuntimeException[] {new IllegalStateException("s3cr3t"), own}) {
            FakeHttpClient http = new FakeHttpClient().raise(raised);
            TradersPostClient client = builder(http).token("t").build();

            TradersPostConnectionException error = assertThrows(TradersPostConnectionException.class,
                () -> client.strategies().create(new CreateStrategyInput()).execute());

            assertTrue(error.isOutcomeUnknown());
            assertFalse(error.isRetryable());
            assertEquals(http.requests.get(0).headers().firstValue("Idempotency-Key"), error.getIdempotencyKey());
            assertTrue(error.getMessage().contains(raised.getClass().getSimpleName()), error.getMessage());
            assertFalse(printed(error).contains("s3cr3t"), printed(error));
            assertSame(raised, assertThrows(RuntimeException.class, () -> client.account().get()), "a read is as it was");
        }
    }

    @Test
    void aRotationWithoutAUsableUrlIsNeverASuccess() {
        String[] results = {"{}", "{\"webhook_id\":\"wh_1\",\"url\":null}", "{\"webhook_id\":\"wh_1\",\"url\":\"\"}", "null", "{\"applied\":true,\"replayed\":true}"};
        for (String result : results) {
            for (String header : new String[] {"false", "true"}) {
                FakeHttpClient http = new FakeHttpClient().answer(200, "{\"dry_run\":false,\"result\":" + result + ",\"preview\":null}", "Idempotent-Replayed", header);
                TradersPostClient client = builder(http).token("t").build();

                TradersPostApiException error = assertThrows(TradersPostApiException.class,
                    () -> client.strategies().rotateWebhook("s").execute(), result);

                assertEquals("secret_not_replayed", error.getCode(), result);
                assertFalse(error.isOutcomeUnknown());
                assertFalse(error.isRetryable());
                assertEquals(http.requests.get(0).headers().firstValue("Idempotency-Key"), error.getIdempotencyKey());
                assertTrue(error.getMessage().contains("getWebhook"), error.getMessage());
                boolean said = header.equals("true") || result.contains("applied");
                assertEquals(said, error.getMessage().contains("already"), error.getMessage());
            }
        }
    }

    @Test
    void aProblemReadFromJsonKeepsEachErrorAsItsOwnKindThroughARoundTrip() throws Exception {
        // A plain mapper, and one that skips unknown members, as Spring Boot's does.
        for (boolean strict : new boolean[] {true, false}) {
            readsProblemErrors(new ObjectMapper().registerModule(new org.openapitools.jackson.nullable.JsonNullableModule())
                .configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, strict));
        }
    }

    private static void readsProblemErrors(ObjectMapper mapper) throws Exception {
        String json = "{\"type\":\"about:blank\",\"title\":\"Invalid\",\"status\":422,\"code\":\"validation_failed\",\"detail\":\"d\",\"errors\":["
            + "{\"field\":\"quantity\",\"message\":\"must be positive\"},"
            + "{\"code\":\"missing_ticker\",\"title\":\"No ticker\",\"description\":null}]}";

        io.traderspost.model.Problem problem = mapper.readValue(json, io.traderspost.model.Problem.class);

        for (io.traderspost.model.Problem read : new io.traderspost.model.Problem[] {problem,
            mapper.readValue(mapper.writeValueAsString(problem), io.traderspost.model.Problem.class)}) {
            assertEquals(2, read.getErrors().size());
            assertEquals("must be positive", ((io.traderspost.model.FieldError) read.getErrors().get(0).getActualInstance()).getMessage());
            assertEquals("missing_ticker", ((io.traderspost.model.SignalError) read.getErrors().get(1).getActualInstance()).getCode());
        }
    }

    @Test
    void anInterruptWhileTheBodyIsReadEndsTheWriteWithAnUnknownOutcomeAndKeepsTheFlag() throws Exception {
        FakeHttpClient http = new FakeHttpClient().deafBody(201);
        TradersPostClient client = builder(http).token("t").build();
        AtomicReference<Throwable> caught = new AtomicReference<>();
        AtomicReference<Boolean> flag = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            try {
                client.strategies().rotateWebhook("s").idempotencyKey("k-1").execute();
            } catch (Throwable thrown) {
                caught.set(thrown);
            }
            flag.set(Thread.currentThread().isInterrupted());
        });
        worker.setDaemon(true);
        worker.start();
        assertTrue(http.reading.await(30, java.util.concurrent.TimeUnit.SECONDS));

        worker.interrupt();
        worker.join(10_000);

        assertFalse(worker.isAlive(), "the call did not end");
        assertTrue(flag.get(), "the interrupt flag is kept");
        TradersPostException error = (TradersPostException) caught.get();
        assertTrue(error.isOutcomeUnknown());
        assertFalse(error.isRetryable());
        assertEquals("k-1", error.getIdempotencyKey().orElse(null));
    }

    @Test
    void aDecodeThatFailsLogsNothingOfTheAnswer() {
        java.util.List<String> logged = new java.util.ArrayList<>();
        java.util.logging.Handler handler = new java.util.logging.Handler() {
            @Override
            public void publish(java.util.logging.LogRecord record) {
                logged.add(record.getMessage() + " " + (record.getThrown() == null ? "" : record.getThrown().toString()));
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        java.util.logging.Logger root = java.util.logging.Logger.getLogger("io.traderspost");
        java.util.logging.Level level = root.getLevel();
        root.setLevel(java.util.logging.Level.ALL);
        handler.setLevel(java.util.logging.Level.ALL);
        root.addHandler(handler);
        try {
            FakeHttpClient http = new FakeHttpClient().answer(200, "{\"dry_run\":false,\"result\":\"s3cret-value\",\"preview\":null}");
            thrown(() -> builder(http).token("t").build().strategies().rotateWebhook("s").execute());
        } finally {
            root.removeHandler(handler);
            root.setLevel(level);
        }

        assertFalse(logged.isEmpty());
        assertFalse(logged.toString().contains("s3cret-value"), logged.toString());
    }

    // Decided on purpose: the app that asked gets the values, in the objects and in their JSON; only toString() hides them.
    @Test
    void theWebhookUrlAndTheStreamTicketAreInJsonAndNotInToString() throws Exception {
        ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();
        io.traderspost.model.WebhookUrl hook = new io.traderspost.model.WebhookUrl().url("https://example.test/s3cret-hook");
        io.traderspost.model.StreamingEndpoint endpoint = new io.traderspost.model.StreamingEndpoint().url("wss://example.test/stream").ticket("s3cret-ticket");
        io.traderspost.model.StreamingSession session = new io.traderspost.model.StreamingSession()
            .endpoints(new io.traderspost.model.StreamingEndpoints().trading(endpoint));

        assertTrue(mapper.writeValueAsString(hook).contains("s3cret-hook"));
        assertFalse(hook.toString().contains("s3cret-hook"));
        for (Object held : new Object[] {endpoint, session}) {
            assertTrue(mapper.writeValueAsString(held).contains("s3cret-ticket"));
            assertFalse(held.toString().contains("s3cret-ticket"));
        }
    }

    // A client of the caller may repeat a request: that its last attempt never connected says nothing of the earlier ones.
    @Test
    void aRefusedConnectionOfTheCallersClientDoesNotSayAWriteWasNotSent() {
        FakeHttpClient http = new FakeHttpClient().fail(new java.net.ConnectException("refused"));
        TradersPostException write = assertThrows(TradersPostException.class,
            () -> builder(http).token("t").build().orders().create("3f8e2a10-aaaa-4bbb-8ccc-0123456789ab", new CreateOrderInput()).idempotencyKey("k-1").execute());

        assertTrue(write.isOutcomeUnknown());
        assertFalse(write.isRetryable());
        assertEquals("k-1", write.getIdempotencyKey().get());
    }

    @Test
    void aConflictWithNoCodeThatCanBeReadLeavesAWriteOfUnknownOutcome() {
        for (String body : new String[] {"", "{\"code\":", "<html>conflict</html>", "{}"}) {
            FakeHttpClient http = new FakeHttpClient().answer(409, body);
            TradersPostException write = assertThrows(TradersPostException.class,
                () -> builder(http).token("t").build().orders().create("3f8e2a10-aaaa-4bbb-8ccc-0123456789ab", new CreateOrderInput()).idempotencyKey("k-1").execute());

            assertTrue(write.isOutcomeUnknown(), body);
            assertFalse(write.isRetryable(), body);
        }
        FakeHttpClient definite = new FakeHttpClient().answer(409, "{\"code\":\"order_not_cancelable\"}", "Content-Type", "application/problem+json");
        assertFalse(assertThrows(TradersPostException.class,
            () -> builder(definite).token("t").build().orders().create("3f8e2a10-aaaa-4bbb-8ccc-0123456789ab", new CreateOrderInput()).execute()).isOutcomeUnknown());
    }

    @Test
    void aPlusInAQueryValueIsSentEncoded() {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{}");
        builder(http).token("t").build().quotes().list("3f8e2a10-aaaa-4bbb-8ccc-0123456789ab", "BRK+B").execute();

        assertTrue(http.requests.get(0).uri().getRawQuery().contains("BRK%2BB"), http.requests.get(0).uri().getRawQuery());
    }

    @Test
    void everyNullableMemberOfAnUpdateSendsTheNullItWasGiven() throws Exception {
        io.traderspost.model.UpdateStrategyInput input = new io.traderspost.model.UpdateStrategyInput().expirationType(null).stopLossType(null);
        String written = new ObjectMapper().registerModule(new org.openapitools.jackson.nullable.JsonNullableModule()).writeValueAsString(input);

        assertTrue(written.contains("\"expiration_type\":null"), written);
        assertTrue(written.contains("\"stop_loss_type\":null"), written);
    }

    private static final String ROTATE_REPLAY = "{\"dry_run\":false,\"result\":{\"applied\":true,\"replayed\":true,\"message\":\"Applied.\"},\"preview\":null}";

    @Test
    void aReplayedRotationThatLeavesOutTheUrlIsAnErrorThatSaysToReadIt() {
        for (boolean withResponse : new boolean[] {false, true}) {
            FakeHttpClient http = new FakeHttpClient().answer(200, ROTATE_REPLAY, "Idempotent-Replayed", "true", "X-Request-Id", "req_replay");
            TradersPostClient client = builder(http).token("t").build();

            TradersPostApiException error = assertThrows(TradersPostApiException.class, () -> {
                if (withResponse) {
                    client.strategies().rotateWebhook("s").idempotencyKey("rotate-1").executeWithResponse();
                } else {
                    client.strategies().rotateWebhook("s").idempotencyKey("rotate-1").execute();
                }
            });

            assertEquals("secret_not_replayed", error.getCode());
            assertFalse(error.isOutcomeUnknown());
            assertFalse(error.isRetryable());
            assertEquals(java.util.Optional.of("rotate-1"), error.getIdempotencyKey());
            assertEquals("req_replay", error.getRequestId());
            assertEquals(200, error.getStatus());
            assertEquals(java.util.List.of("true"), error.getHeaders().get("Idempotent-Replayed"));
            assertTrue(error.getMessage().contains("getWebhook"), error.getMessage());
            assertEquals(1, http.requests.size());
        }
    }

    @Test
    void aRotationThatCarriesTheUrlReturnsItReplayedOrNot() {
        for (String replayed : new String[] {"false", "true"}) {
            FakeHttpClient http = new FakeHttpClient().answer(200, "{\"dry_run\":false,\"result\":{\"webhook_id\":\"wh_1\",\"url\":\"https://example.test/hook\"},\"preview\":null}", "Idempotent-Replayed", replayed);

            assertEquals("https://example.test/hook", builder(http).token("t").build().strategies().rotateWebhook("s").execute().getUrl());
        }
    }

    @Test
    void anAnswerOfAnOperationWithASecretThatCannotBeReadKeepsNoBody() {
        String session = "{\"subprotocol\":\"traderspost.v1\",\"endpoints\":\"tkt-SECRET\"}";
        String webhook = "{\"webhook_id\":\"wh_1\",\"url\":{\"hook\":\"tkt-SECRET\"}}";
        String rotated = "{\"dry_run\":false,\"result\":\"tkt-SECRET\",\"preview\":null}";
        java.util.List<java.util.function.Consumer<TradersPostClient>> calls = java.util.List.of(
            client -> client.streaming().open().execute(),
            client -> client.strategies().getWebhook("s"),
            client -> client.strategies().rotateWebhook("s").execute());
        String[] bodies = {session, webhook, rotated};

        for (int i = 0; i < bodies.length; i++) {
            for (String body : new String[] {bodies[i], "<html>tkt-SECRET</html>"}) {
                TradersPostClient client = builder(new FakeHttpClient().answer(200, body)).token("t").build();
                java.util.function.Consumer<TradersPostClient> call = calls.get(i);

                TradersPostException error = assertThrows(TradersPostException.class, () -> call.accept(client));

                assertEquals(null, error.getBody(), body);
                assertFalse(printed(error).contains("SECRET"), printed(error));
                assertTrue(error.getMessage().contains("left out"), error.getMessage());
            }
        }
    }

    @Test
    void anyOtherAnswerThatCannotBeReadKeepsItsBodyAndTheMessageRepeatsNoneOfIt() {
        for (String body : new String[] {"{\"id\":\"s\",\"created_at\":\"trader@example.com\"}", "<html>trader@example.com</html>"}) {
            TradersPostClient client = builder(new FakeHttpClient().answer(200, body)).token("t").build();

            TradersPostException error = assertThrows(TradersPostException.class, () -> client.strategies().get("s"));

            assertEquals(body, error.getBody());
            assertFalse(printed(error).contains("trader@example.com"), printed(error));
        }
    }

    @Test
    void serializingAnAuthorizationRequestWritesNoCodeVerifier() throws Exception {
        AuthorizationRequest request = OAuth.builder().clientId("app").build().newAuthorizationRequest("https://app.example.test/callback", Scope.defaults());

        String json = new ObjectMapper().writeValueAsString(request);

        assertFalse(json.contains(request.getCodeVerifier()), json);
        assertTrue(json.contains(request.getState()), json);
    }

    @Test
    void aNullReadByAPlainObjectMapperIsStillSentToClearTheSetting() throws Exception {
        com.fasterxml.jackson.databind.ObjectMapper plain = new com.fasterxml.jackson.databind.ObjectMapper();
        FakeHttpClient http = new FakeHttpClient();
        for (int i = 0; i < 3; i++) {
            http.answer(200, "{\"dry_run\":false,\"result\":{\"id\":\"s\"},\"preview\":null}");
        }
        TradersPostClient client = builder(http).token("t").build();

        client.strategies().update("s").body(plain.readValue("{\"name\":\"Renamed\",\"strike_count\":null}", io.traderspost.model.UpdateStrategyInput.class)).execute();
        client.strategies().update("s").body(plain.readValue("{\"strike_count\":6}", io.traderspost.model.UpdateStrategyInput.class)).execute();
        client.strategies().update("s").body(new io.traderspost.model.UpdateStrategyInput().name("Built")).execute();

        assertTrue(sentBody(http, 0).contains("\"strike_count\":null"), sentBody(http, 0));
        assertEquals("{\"strike_count\":6}", sentBody(http, 1));
        assertEquals("{\"name\":\"Built\"}", sentBody(http, 2));
    }

    @Test
    void aCallMadeInsideTheResponseCallbackLeavesTheOuterCallItsKeyRequestIdAndUnknownOutcome() {
        FakeHttpClient http = new FakeHttpClient().answer(201, "{\"name\":{\"not\":\"text\"}}", "X-Request-Id", "req_outer")
            .answer(200, "{\"name\":\"nested\"}", "X-Request-Id", "req_nested");
        TradersPostClient client = builder(http).token("t").build();

        TradersPostException error = assertThrows(TradersPostException.class, () -> client.strategies().create(new CreateStrategyInput())
            .execute(RequestOptions.builder().onResponse(answer -> client.account().get()).build()));

        assertEquals(2, http.requests.size());
        assertTrue(error.isOutcomeUnknown(), "the write was answered with a 2xx that cannot be read");
        assertEquals(http.requests.get(0).headers().firstValue("Idempotency-Key"), error.getIdempotencyKey());
        assertEquals("req_outer", error.getRequestId());
    }

    @Test
    void anOnResponseThatThrowsAfterARefusalDoesNotCallItUnknown() {
        FakeHttpClient http = new FakeHttpClient().answer(422, "{\"code\":\"x\"}");
        TradersPostClient client = builder(http).token("t").build();

        IllegalStateException caught = assertThrows(IllegalStateException.class, () -> client.strategies().create(new CreateStrategyInput())
            .execute(RequestOptions.builder().onResponse(answer -> {
                throw new IllegalStateException("x");
            }).build()));

        assertFalse(((TradersPostException) caught.getSuppressed()[0]).isOutcomeUnknown());
    }

    @Test
    void credentialsInAnAddressAreRefusedAndNeverPrinted() {
        for (String url : new String[] {"https://user:s3cr3t@api.traderspost.io", "ftp://user:s3cr3t@api.traderspost.io", "https://user:s3cr3t@api traderspost.io"}) {
            TradersPostConfigurationException refused = assertThrows(TradersPostConfigurationException.class,
                () -> TradersPostClient.builder().token("t").baseUrl(url).build(), url);
            assertFalse(printed(refused).contains("s3cr3t"), printed(refused));
        }
        TradersPostConfigurationException gateway = assertThrows(TradersPostConfigurationException.class,
            () -> TradersPostClient.builder().token("t").gatewayUrl("wss://user:s3cr3t@stream.traderspost.io").build());
        assertFalse(printed(gateway).contains("s3cr3t"), printed(gateway));
        String builder = OAuth.builder().baseUrl("https://user:s3cr3t@api.traderspost.io").toString();
        assertFalse(builder.contains("s3cr3t"), builder);
    }

    @Test
    void anAddressIsCheckedWhenTheClientIsBuiltWithoutRegardToTheCaseOfItsScheme() {
        TradersPostClient.builder().token("t").baseUrl("HTTPS://api.traderspost.io").build();
        assertThrows(TradersPostConfigurationException.class, () -> TradersPostClient.builder().token("t").gatewayUrl("ftp://stream.traderspost.io").build());
        assertThrows(TradersPostConfigurationException.class, () -> TradersPostClient.builder().token("t").baseUrl("https://api.traderspost.io?a=b").build());
        assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().baseUrl("https://api.traderspost.io?a=b").build());
        assertThrows(TradersPostConfigurationException.class, () -> OAuth.builder().baseUrl("https://api.traderspost.io#a").build());
    }

    @Test
    void aHeaderNameThatCannotBeSentOrIsTheSdksIsRefused() {
        for (String name : new String[] {"X-Bad\r\nName", "", "X-Caf\u00e9", "X Space", "Host", "content-length", "Connection", "X-TradersPost-Never-Retried", "x-traderspost-anything"}) {
            assertThrows(TradersPostInvalidArgumentException.class, () -> RequestOptions.builder().header(name, "v"), name);
        }
        RequestOptions.builder().header("X-Trace-Id", "v").build();
    }

    @Test
    void onlyTheSdksOwnMarkersAreHiddenFromTheResponseCallback() {
        FakeHttpClient http = new FakeHttpClient().answer(500, "{}", "X-TradersPost-Version", "2026-01", "X-TradersPost-Outcome-Unknown", "forged");
        TradersPostClient client = builder(http).token("t").build();
        java.util.List<io.traderspost.ResponseMetadata> seen = new java.util.ArrayList<>();

        thrown(() -> client.account().get(RequestOptions.builder().onResponse(seen::add).build()));

        assertEquals("2026-01", seen.get(0).getHeader("X-TradersPost-Version").orElse(null));
        assertFalse(seen.get(0).getHeader("X-TradersPost-Outcome-Unknown").isPresent());
    }

    @Test
    void anAnswerWhoseContentEncodingListsGzipIsDecompressed() throws Exception {
        com.sun.net.httpserver.HttpServer api = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        api.createContext("/", exchange -> {
            boolean write = exchange.getRequestMethod().equals("POST");
            java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
            try (java.util.zip.GZIPOutputStream gzip = new java.util.zip.GZIPOutputStream(bytes)) {
                gzip.write((write ? UNKNOWN : "{\"name\":\"n\"}").getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
            exchange.getRequestBody().readAllBytes();
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.getResponseHeaders().set("Content-Encoding", "identity, gzip");
            exchange.sendResponseHeaders(write ? 422 : 200, bytes.size());
            exchange.getResponseBody().write(bytes.toByteArray());
            exchange.close();
        });
        api.start();
        try {
            TradersPostClient client = TradersPostClient.builder().token("t").baseUrl("http://127.0.0.1:" + api.getAddress().getPort()).build();

            assertEquals("n", client.account().get().getName());
            assertTrue(thrown(() -> client.strategies().create(new CreateStrategyInput()).execute()).isOutcomeUnknown());
        } finally {
            api.stop(0);
        }
    }

    @Test
    void anErrorWhoseBodyCannotBeUnpackedKeepsItsStatusAndLeavesAWriteOfUnknownOutcome() throws Exception {
        java.io.ByteArrayOutputStream packed = new java.io.ByteArrayOutputStream();
        try (java.util.zip.GZIPOutputStream gzip = new java.util.zip.GZIPOutputStream(packed)) {
            gzip.write(UNKNOWN.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }
        java.util.List<byte[]> bodies = new java.util.ArrayList<>(java.util.List.of(new byte[0], "plain text".getBytes(java.nio.charset.StandardCharsets.UTF_8),
            java.util.Arrays.copyOf(packed.toByteArray(), 15)));
        // Whole gzip streams of what is no answer of the API: nothing, and JSON cut short.
        for (String whole : new String[] {"", "{\"code\":\"x\",\"outcome_unk"}) {
            java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
            try (java.util.zip.GZIPOutputStream gzip = new java.util.zip.GZIPOutputStream(bytes)) {
                gzip.write(whole.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
            bodies.add(bytes.toByteArray());
        }
        java.util.concurrent.atomic.AtomicReference<Object[]> answer = new java.util.concurrent.atomic.AtomicReference<>();
        com.sun.net.httpserver.HttpServer api = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        api.createContext("/", exchange -> {
            byte[] body = (byte[]) answer.get()[2];
            exchange.getRequestBody().readAllBytes();
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.getResponseHeaders().set("Content-Encoding", (String) answer.get()[1]);
            exchange.getResponseHeaders().set("Retry-After", "1");
            // One connection each: JDK 11 can fail a request sent on one that this server has just given up.
            exchange.getResponseHeaders().set("Connection", "close");
            exchange.sendResponseHeaders((Integer) answer.get()[0], body.length == 0 ? -1 : body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        api.start();
        try {
            TradersPostClient client = TradersPostClient.builder().token("t").baseUrl("http://127.0.0.1:" + api.getAddress().getPort()).build();
            for (int status : new int[] {408, 409, 500, 502, 503, 504, 422}) {
                for (String encoding : new String[] {"gzip", "deflate", "br", "x-unknown"}) {
                    for (byte[] body : bodies) {
                        answer.set(new Object[] {status, encoding, body});
                        String told = status + " " + encoding + " " + body.length;

                        TradersPostException write = thrown(() -> client.strategies().enable("s").idempotencyKey("key-123").execute());

                        assertEquals(status, write.getStatus(), told);
                        assertEquals(status != 422, write.isOutcomeUnknown(), told);
                        assertFalse(status != 422 && write.isRetryable(), told);
                        assertEquals("key-123", write.getIdempotencyKey().orElse(""), told);
                    }
                }
            }
        } finally {
            api.stop(0);
        }
    }

    @Test
    void foreignBytesInABodyOrAHeaderNeverRaiseAnythingButAnSdkError() throws Exception {
        java.io.ByteArrayOutputStream packed = new java.io.ByteArrayOutputStream();
        try (java.util.zip.GZIPOutputStream gzip = new java.util.zip.GZIPOutputStream(packed)) {
            gzip.write(new byte[] {(byte) 0xC9, 'c', 'h', 'e', 'c'});
        }
        byte[][] bodies = {packed.toByteArray(), "<html>\u00c9chec</html>".getBytes(java.nio.charset.StandardCharsets.UTF_16), {(byte) 0xC9, 0, (byte) 0xFF, (byte) 0xFE, 7}};
        String[] headers = {
            "Content-Type: application/json; charset=bogus", "Content-Type: application/json; charset=\"\"", "Content-Type: \u00c9chec; charset=\u00c9",
            "Retry-After: \u00c9", "WWW-Authenticate: Bearer error=\"\u00c9chec", "Content-Encoding: gzip",
        };
        java.net.ServerSocket server = new java.net.ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress());
        java.util.concurrent.atomic.AtomicReference<Object[]> answer = new java.util.concurrent.atomic.AtomicReference<>();
        Thread serving = new Thread(() -> {
            while (!server.isClosed()) {
                try (java.net.Socket socket = server.accept()) {
                    socket.getInputStream().read(new byte[65536]);
                    byte[] body = (byte[]) answer.get()[2];
                    String head = "HTTP/1.1 " + answer.get()[0] + " X\r\n" + answer.get()[1] + "\r\nConnection: close\r\nContent-Length: " + body.length + "\r\n\r\n";
                    socket.getOutputStream().write(head.getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));
                    socket.getOutputStream().write(body);
                } catch (java.io.IOException ignored) {
                    // The next call is served on its own connection.
                }
            }
        });
        serving.setDaemon(true);
        serving.start();
        try (server) {
            TradersPostClient client = TradersPostClient.builder().token("t").baseUrl("http://127.0.0.1:" + server.getLocalPort()).build();
            for (int status : new int[] {200, 502}) {
                for (String header : headers) {
                    for (byte[] body : bodies) {
                        answer.set(new Object[] {status, header, body});
                        String told = status + " " + header + " " + body.length;

                        TradersPostException order = thrown(() -> client.orders().create(ACCOUNT, new CreateOrderInput().symbol("AAPL")).idempotencyKey("key-123").execute());

                        assertTrue(order.isOutcomeUnknown(), told + " " + order);
                        assertFalse(order.isRetryable(), told);
                        assertEquals("key-123", order.getIdempotencyKey().orElse(""), told);
                    }
                }
            }
        }
    }

    @Test
    void aConflictWhoseCodeIsNoTextLeavesAWriteOfUnknownOutcome() {
        for (String code : new String[] {"1", "true"}) {
            TradersPostClient client = builder(new FakeHttpClient().answer(409, "{\"code\":" + code + "}")).token("t").build();

            assertTrue(thrown(() -> client.strategies().enable("s").execute()).isOutcomeUnknown(), code);
        }
    }
}
