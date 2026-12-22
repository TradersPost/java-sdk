package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConnectionException;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostTimeoutException;
import io.traderspost.model.CreateOrderInput;
import io.traderspost.model.CreateStrategyInput;
import io.traderspost.model.OrderSide;
import io.traderspost.model.OrderType;
import java.io.IOException;
import java.util.Optional;
import java.net.ConnectException;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/**
 * The SDK never retries: every failure is thrown at once, with what the caller needs to decide (status, headers, body, the
 * {@code Retry-After}, the {@code Idempotency-Key} a write was sent with). {@link TradersPostException#isRetryable()} is advice, true
 * only where sending the same call again (with the same key) is safe. A body that stalls after the headers is a timeout, and is
 * not read forever.
 */
class RetryPolicyTest {
    private static final String ACCOUNT = "9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26";
    private static final String OK = "{\"name\":\"Fake\"}";

    private static TradersPostClient client(FakeHttpClient http) {
        return TradersPostClient.builder().token("t").baseUrl("http://localhost").httpClient(http).timeout(Duration.ofSeconds(10)).build();
    }

    /** For a body that never ends: the timeout is the outcome the test expects, so a short one cannot make it flaky. */
    private static TradersPostClient stalled(FakeHttpClient http) {
        return TradersPostClient.builder().token("t").baseUrl("http://localhost").httpClient(http).timeout(Duration.ofMillis(150)).build();
    }

    private static final Consumer<TradersPostClient> READ = client -> client.account().get();
    private static final Consumer<TradersPostClient> WRITE = client -> client.strategies().create(new CreateStrategyInput()).execute();
    private static final Consumer<TradersPostClient> ORDER = client -> client.orders().create(ACCOUNT,
        new CreateOrderInput().symbol("AAPL").side(OrderSide.BUY).orderType(OrderType.MARKET).quantity("10")).execute();

    /** Whether the exception of a call that got this one answer (no retries) says the call may be sent again. */
    private static boolean retryableAfter(Consumer<TradersPostClient> call, FakeHttpClient http) {
        TradersPostException error = assertThrows(TradersPostException.class, () -> call.accept(client(http)));
        assertEquals(1, http.requests.size());
        return error.isRetryable();
    }

    private static void matrix(Consumer<TradersPostClient> call, boolean r429, boolean r502, boolean r503, boolean r503RetryAfter, boolean r504, boolean connect, boolean reset, boolean timeout) {
        assertEquals(r429, retryableAfter(call, new FakeHttpClient().answer(429, "{}", "Retry-After", "1")), "429");
        assertEquals(r502, retryableAfter(call, new FakeHttpClient().answer(502, "{}")), "502");
        assertEquals(r503, retryableAfter(call, new FakeHttpClient().answer(503, "{}")), "503");
        assertEquals(r503RetryAfter, retryableAfter(call, new FakeHttpClient().answer(503, "{}", "Retry-After", "1")), "503 with Retry-After");
        assertEquals(r504, retryableAfter(call, new FakeHttpClient().answer(504, "{}")), "504");
        assertEquals(connect, retryableAfter(call, new FakeHttpClient().fail(new ConnectException("refused"))), "connection refused");
        assertEquals(reset, retryableAfter(call, new FakeHttpClient().fail(new IOException("connection reset"))), "reset");
        assertEquals(timeout, retryableAfter(call, new FakeHttpClient().fail(new HttpTimeoutException("no answer"))), "timeout");
        for (int status : new int[] {400, 401, 403, 404, 409, 422, 500}) {
            assertFalse(retryableAfter(call, new FakeHttpClient().answer(status, "{}")), "" + status);
        }
    }

    @Test
    void aReadIsRetryableAfter429And5xxGatewayAnswersAndAnyFailureToGetAnAnswer() {
        matrix(READ, true, true, true, true, true, true, true, true);
    }

    @Test
    void aWriteIsRetryableOnlyWhereTheClientRepeatsItAndNothingCanHaveBeenApplied() {
        matrix(WRITE, true, false, false, true, false, true, false, false);
    }

    @Test
    void anOrderIsRetryableOnlyAfter429OrAFailureBeforeTheRequestWasSent() {
        matrix(ORDER, true, false, false, false, false, true, false, false);
    }

    @Test
    void aWriteIsNotRetryableAfterA503ThatSaysTheOutcomeIsUnknownOrTheKeyIsKept() {
        assertFalse(retryableAfter(WRITE, new FakeHttpClient().answer(503, "{\"outcome_unknown\": true}", "Retry-After", "1")));
        assertFalse(retryableAfter(WRITE, new FakeHttpClient().answer(503, "{}", "Retry-After", "1", "Idempotency-Key-Kept", "true")));
    }

    @Test
    void theMarkTheClientUsesToSayItIsNotShownInTheHeadersOfTheException() {
        FakeHttpClient http = new FakeHttpClient().answer(503, "{}", "Retry-After", "1", "X-Request-Id", "req_1");

        TradersPostException error = assertThrows(TradersPostException.class, () -> client(http).account().get());

        assertEquals(1, error.getHeaders().keySet().stream().filter(name -> name.equalsIgnoreCase("X-Request-Id")).count());
        assertTrue(error.getHeaders().keySet().stream().noneMatch(name -> name.toLowerCase().contains("repeatable")), error.getHeaders().toString());
    }

    @Test
    void theClientNeverRetriesAndThrowsTheFirstFailureAtOnce() {
        FakeHttpClient read = new FakeHttpClient().answer(503, "{}", "Retry-After", "1").answer(200, OK);
        TradersPostException error = assertThrows(TradersPostException.class, () -> client(read).account().get());
        assertEquals(1, read.requests.size());
        assertTrue(error.isRetryable(), "advice: repeating a read is safe");

        FakeHttpClient lost = new FakeHttpClient().fail(new java.net.ConnectException("refused")).answer(200, OK);
        assertThrows(TradersPostConnectionException.class, () -> client(lost).account().get());
        assertEquals(1, lost.requests.size());
    }

    @Test
    void anExceptionCarriesTheStatusTheHeadersTheBodyAndTheRetryAfter() {
        String body = "{\"code\":\"rate_limited\",\"detail\":\"Slow down.\"}";
        FakeHttpClient http = new FakeHttpClient().answer(429, body, "Retry-After", "7", "X-Request-Id", "req_9", "X-RateLimit-Remaining", "0");

        TradersPostException error = assertThrows(TradersPostException.class, () -> client(http).account().get());

        assertEquals(429, error.getStatus());
        assertEquals(Optional.of(Duration.ofSeconds(7)), error.getRetryAfter());
        assertEquals(body, error.getBody());
        assertEquals("rate_limited", error.getProblem().getCode());
        assertEquals("req_9", error.getRequestId());
        assertEquals("0", error.getHeaders().get("X-RateLimit-Remaining").get(0));
        assertEquals("7", error.getHeaders().get("Retry-After").get(0));
    }

    @Test
    void theRetryAfterIsReadInSecondsOrAsAnHttpDateAndIsEmptyWithoutOne() {
        String date = java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME.format(java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC).plusSeconds(90));
        Duration fromDate = assertThrows(TradersPostException.class, () -> client(new FakeHttpClient().answer(503, "{}", "Retry-After", date)).account().get()).getRetryAfter().get();
        assertTrue(fromDate.getSeconds() > 80 && fromDate.getSeconds() <= 90, fromDate.toString());

        assertEquals(Optional.empty(), assertThrows(TradersPostException.class, () -> client(new FakeHttpClient().answer(503, "{}")).account().get()).getRetryAfter());
        assertEquals(Optional.empty(), assertThrows(TradersPostException.class, () -> client(new FakeHttpClient().answer(503, "{}", "Retry-After", "soon")).account().get()).getRetryAfter());
    }

    @Test
    void aWriteExceptionSaysWhichIdempotencyKeyItWasSentWithAndAReadHasNone() {
        FakeHttpClient generated = new FakeHttpClient().answer(504, "{}");
        TradersPostException made = assertThrows(TradersPostException.class, () -> WRITE.accept(client(generated)));
        assertEquals(generated.requests.get(0).headers().firstValue("Idempotency-Key").get(), made.getIdempotencyKey().get());

        FakeHttpClient own = new FakeHttpClient().fail(new IOException("reset"));
        TradersPostConnectionException lost = assertThrows(TradersPostConnectionException.class,
            () -> client(own).strategies().create(new CreateStrategyInput()).idempotencyKey("signal-4711").execute());
        assertEquals(Optional.of("signal-4711"), lost.getIdempotencyKey());
        assertEquals("reset", lost.getCause().getMessage());
        assertFalse(lost.isRetryable());

        TradersPostException read = assertThrows(TradersPostException.class, () -> client(new FakeHttpClient().answer(503, "{}")).account().get());
        assertEquals(Optional.empty(), read.getIdempotencyKey());
        assertTrue(read.getHeaders().keySet().stream().noneMatch(name -> name.toLowerCase().startsWith("x-traderspost")), read.getHeaders().toString());
    }

    @Test
    void aWriteRepeatedWithTheSameKeyAfterAnUnknownOutcomeIsTheSameRequest() {
        FakeHttpClient http = new FakeHttpClient().answer(504, "{}").answer(200, OK);
        TradersPostException error = assertThrows(TradersPostException.class, () -> WRITE.accept(client(http)));
        assertFalse(error.isRetryable());

        try {
            client(http).strategies().create(new CreateStrategyInput()).idempotencyKey(error.getIdempotencyKey().get()).execute();
        } catch (RuntimeException unreadable) {
            // the answer is not a strategy; the requests are what is looked at
        }

        assertEquals(2, http.requests.size());
        assertEquals(http.requests.get(0).headers().firstValue("Idempotency-Key").get(), http.requests.get(1).headers().firstValue("Idempotency-Key").get());
    }

    @Test
    void aWriteAnsweredWithA2xxThatCannotBeReadHasAnUnknownOutcomeAndItsKey() {
        for (String body : new String[] {"<html>Bad gateway</html>", "{\"dry_run\":false,\"result\":{", "", "[]", "{}"}) {
            FakeHttpClient http = new FakeHttpClient().answer(200, body);
            TradersPostException error = assertThrows(TradersPostException.class, () -> ORDER.accept(client(http)), body);

            assertTrue(error.isOutcomeUnknown(), body);
            assertFalse(error.isRetryable(), body);
            assertEquals(200, error.getStatus(), body);
            assertEquals(http.requests.get(0).headers().firstValue("Idempotency-Key"), error.getIdempotencyKey(), body);
        }
    }

    @Test
    void aReadAnsweredWithA2xxThatCannotBeReadHasNoUnknownOutcome() {
        TradersPostException error = assertThrows(TradersPostException.class, () -> client(new FakeHttpClient().answer(200, "<html></html>")).account().get());

        assertFalse(error.isOutcomeUnknown());
        assertEquals(Optional.empty(), error.getIdempotencyKey());
    }

    @Test
    void anInterruptedWriteHasAnUnknownOutcomeAndItsKey() {
        FakeHttpClient http = new FakeHttpClient().hang();
        Thread.currentThread().interrupt();
        TradersPostConnectionException error = assertThrows(TradersPostConnectionException.class, () -> ORDER.accept(client(http)));

        assertTrue(Thread.interrupted(), "the flag is kept");
        assertTrue(error.isOutcomeUnknown());
        assertFalse(error.isRetryable());
        assertEquals(http.requests.get(0).headers().firstValue("Idempotency-Key"), error.getIdempotencyKey());
    }

    @Test
    void anErrorOrRuntimeExceptionThatCutsOffAWriteGoesOnAsItIsAndCarriesTheKeyAndTheUnknownOutcome() {
        for (Throwable raised : new Throwable[] {new AssertionError("stop"), new java.util.concurrent.CancellationException("stop")}) {
            FakeHttpClient http = new FakeHttpClient().raise(raised);
            Throwable caught = assertThrows(Throwable.class, () -> ORDER.accept(client(http)));

            assertSame(raised, caught);
            TradersPostException note = (TradersPostException) caught.getSuppressed()[0];
            assertTrue(note.isOutcomeUnknown());
            assertFalse(note.isRetryable());
            assertEquals(http.requests.get(0).headers().firstValue("Idempotency-Key"), note.getIdempotencyKey());
        }

        AssertionError read = new AssertionError("stop");
        assertThrows(AssertionError.class, () -> client(new FakeHttpClient().raise(read)).account().get());
        assertEquals(0, read.getSuppressed().length);
    }

    @Test
    void aWriteInterruptedWhileItsBodyStallsHasAnUnknownOutcomeAndKeepsTheFlag() throws Exception {
        FakeHttpClient http = new FakeHttpClient().stalledBody(201, true);
        java.util.concurrent.atomic.AtomicReference<TradersPostException> failure = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicBoolean flag = new java.util.concurrent.atomic.AtomicBoolean();
        Thread caller = new Thread(() -> {
            try {
                ORDER.accept(client(http));
            } catch (TradersPostException error) {
                failure.set(error);
                flag.set(Thread.currentThread().isInterrupted());
            }
        });
        caller.start();
        while (caller.getState() != Thread.State.TIMED_WAITING) {
            Thread.sleep(1);
        }
        caller.interrupt();
        caller.join(30000);

        assertTrue(failure.get().isOutcomeUnknown());
        assertEquals(http.requests.get(0).headers().firstValue("Idempotency-Key"), failure.get().getIdempotencyKey());
        assertTrue(flag.get(), "the flag is kept");
    }

    @Test
    void aBodyThatStallsAfterTheHeadersIsATimeoutAndAWriteIsNotSentAgain() {
        for (boolean failsWhenClosed : new boolean[] {true, false}) {
            FakeHttpClient http = new FakeHttpClient().stalledBody(201, failsWhenClosed).answer(201, OK);
            TradersPostTimeoutException error = assertThrows(TradersPostTimeoutException.class, () -> ORDER.accept(stalled(http)));

            assertEquals(1, http.requests.size(), "it may have been applied: not sent again");
            assertFalse(error.isRetryable());
            assertEquals(0, error.getStatus());
        }
    }

    @Test
    void aBodyThatStallsAfterTheHeadersOfAReadIsATimeoutThatIsNotRetriedButAdvisedAsRetryable() {
        FakeHttpClient http = new FakeHttpClient().stalledBody(200, true).answer(200, OK);

        TradersPostTimeoutException error = assertThrows(TradersPostTimeoutException.class, () -> stalled(http).account().get());

        assertEquals(1, http.requests.size());
        assertTrue(error.isRetryable());
    }

    @Test
    void aStalledBodyOfAnErrorAnswerIsGuardedToo() {
        FakeHttpClient http = new FakeHttpClient().stalledBody(503, true, "Retry-After", "1").answer(200, OK);

        assertThrows(TradersPostTimeoutException.class, () -> WRITE.accept(stalled(http)));
        assertEquals(1, http.requests.size());
    }

    @Test
    void aBodyThatBreaksAfterTheHeadersIsAConnectionFailureAdvisedAsRetryableForAReadAndNotForAWrite() {
        FakeHttpClient read = new FakeHttpClient().brokenBody(200, new IOException("connection reset")).answer(200, OK);
        TradersPostConnectionException broken = assertThrows(TradersPostConnectionException.class, () -> client(read).account().get());
        assertEquals(1, read.requests.size());
        assertTrue(broken.isRetryable());
        assertEquals("connection reset", broken.getCause().getMessage());

        // Even a failure that looks like one before the request was sent is not, once the answer had started.
        FakeHttpClient write = new FakeHttpClient().brokenBody(201, new ConnectException("reset")).answer(201, OK);
        TradersPostConnectionException error = assertThrows(TradersPostConnectionException.class, () -> ORDER.accept(client(write)));
        assertEquals(1, write.requests.size());
        assertFalse(error.isRetryable());
    }
}
