package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.RequestOptions;
import io.traderspost.ResponseMetadata;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConnectionException;
import io.traderspost.TradersPostInvalidArgumentException;
import io.traderspost.TradersPostNotFoundException;
import io.traderspost.TradersPostTimeoutException;
import io.traderspost.model.CreateStrategyInput;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** The options of one call: they apply to that call and leave the client as it was. */
class OptionsTest {
    private static final String OK = "{\"name\":\"Fake\"}";

    private static TradersPostClient client(FakeHttpClient http) {
        return TradersPostClient.builder().token("t").baseUrl("http://localhost").httpClient(http).timeout(Duration.ofSeconds(10)).build();
    }

    @Test
    void aCallTimesOutOnItsOwnShortTimeoutWhileTheDefaultWouldNot() {
        FakeHttpClient http = new FakeHttpClient().stalledBody(200, true).answer(200, OK);
        TradersPostClient client = client(http);

        assertThrows(TradersPostTimeoutException.class, () -> client.account().get(RequestOptions.withTimeout(Duration.ofMillis(150))));

        assertEquals(Duration.ofMillis(150), http.requests.get(0).timeout().get());
        client.account().get();
        assertEquals(Duration.ofSeconds(10), http.requests.get(1).timeout().get(), "the client's timeout is untouched");
    }

    @Test
    void aTimeoutOptionIsPositive() {
        assertThrows(TradersPostInvalidArgumentException.class, () -> RequestOptions.builder().timeout(Duration.ZERO));
    }

    @Test
    void extraHeadersGoWithThatCallOnlyAndTheSdksOwnCannotBeSet() {
        FakeHttpClient http = new FakeHttpClient().answer(200, OK);
        TradersPostClient client = client(http);

        client.account().get(RequestOptions.builder().header("X-Trace-Id", "trace-1").build());
        client.account().get();

        assertEquals("trace-1", http.requests.get(0).headers().firstValue("X-Trace-Id").get());
        assertTrue(http.requests.get(1).headers().firstValue("X-Trace-Id").isEmpty());
        assertEquals("Bearer t", http.requests.get(0).headers().firstValue("Authorization").get());
        for (String reserved : new String[] {"Authorization", "content-type", "ACCEPT", "Idempotency-Key"}) {
            assertThrows(TradersPostInvalidArgumentException.class, () -> RequestOptions.builder().header(reserved, "x"), reserved);
        }
    }

    @Test
    void anIdempotencyKeyOptionReplacesTheAutomaticOneOfAWriteAndIsRefusedOnARead() {
        FakeHttpClient http = new FakeHttpClient().answer(200, OK);
        TradersPostClient client = client(http);

        try {
            client.strategies().create(new CreateStrategyInput()).execute(RequestOptions.builder().idempotencyKey("my-key").build());
        } catch (RuntimeException unreadable) {
            // the answer is not a strategy; the request is what is looked at
        }
        assertEquals("my-key", http.requests.get(0).headers().firstValue("Idempotency-Key").get());

        assertThrows(TradersPostInvalidArgumentException.class, () -> client.account().get(RequestOptions.builder().idempotencyKey("k").build()));
        assertEquals(1, http.requests.size(), "a read with a key is refused before anything is sent");
    }

    @Test
    void theResponseCallbackGetsTheStatusHeadersAndRequestIdOfASuccessAndOfAnError() {
        FakeHttpClient http = new FakeHttpClient().answer(200, OK, "X-Request-Id", "req_1", "X-RateLimit-Remaining", "9").answer(404, "{}", "X-Request-Id", "req_2");
        TradersPostClient client = client(http);
        List<ResponseMetadata> seen = new ArrayList<>();
        RequestOptions options = RequestOptions.builder().onResponse(seen::add).build();

        client.account().get(options);
        assertThrows(TradersPostNotFoundException.class, () -> client.account().get(options));

        assertEquals(2, seen.size());
        assertEquals(200, seen.get(0).getStatusCode());
        assertEquals("req_1", seen.get(0).getRequestId().get());
        assertEquals("9", seen.get(0).getHeader("x-ratelimit-remaining").get());
        assertEquals(404, seen.get(1).getStatusCode());
        assertEquals("req_2", seen.get(1).getRequestId().get());
        assertTrue(seen.get(0).getHeaders().keySet().stream().noneMatch(name -> name.toLowerCase().startsWith("x-traderspost-")));
    }

    @Test
    void optionsCoverTheRequestStyleAndPaging() {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"data\":[]}");
        TradersPostClient client = client(http);
        RequestOptions options = RequestOptions.builder().header("X-Trace-Id", "t").build();

        client.strategies().list().execute(options);
        client.strategies().list().executeWithResponse(options);
        for (Object ignored : client.strategies().list().autoPagingIterable(options)) {
            // none
        }

        assertEquals(3, http.requests.size());
        assertTrue(http.requests.stream().allMatch(request -> request.headers().firstValue("X-Trace-Id").isPresent()));
    }

    @Test
    void interruptingTheThreadCancelsTheCallAndKeepsTheFlag() throws Exception {
        FakeHttpClient http = new FakeHttpClient().hang();
        AtomicReference<RuntimeException> failure = new AtomicReference<>();
        AtomicReference<Boolean> flag = new AtomicReference<>();
        Thread caller = new Thread(() -> {
            try {
                client(http).account().get();
            } catch (RuntimeException error) {
                failure.set(error);
                flag.set(Thread.currentThread().isInterrupted());
            }
        });
        caller.start();
        while (http.requests.isEmpty()) {
            Thread.sleep(1);
        }
        caller.interrupt();
        caller.join(30000);

        assertFalse(caller.isAlive());
        assertTrue(failure.get() instanceof TradersPostConnectionException, String.valueOf(failure.get()));
        assertEquals(Boolean.TRUE, flag.get());
        assertTrue(failure.get().getCause() instanceof InterruptedException);
    }
}
