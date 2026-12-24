package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.OAuth;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostException;
import io.traderspost.model.CreateOrderInput;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class OAuthInterruptTest {
    @Test
    void anInterruptWhileTheTokenAnswerIsReadEndsTheRefreshAndKeepsTheFlag() throws Exception {
        FakeHttpClient http = new FakeHttpClient().deafBody(200);
        OAuth oauth = OAuth.builder().clientId("app").tokenEndpoint("https://example.test/oauth/token").httpClient(http).build();
        AtomicBoolean flag = new AtomicBoolean();
        Thread worker = new Thread(() -> {
            try {
                oauth.refresh("r1");
            } catch (TradersPostException ended) {
                // Expected: the call was interrupted.
            }
            flag.set(Thread.currentThread().isInterrupted());
        });
        worker.setDaemon(true);
        worker.start();
        assertTrue(http.reading.await(30, TimeUnit.SECONDS));

        worker.interrupt();
        worker.join(5_000);

        assertFalse(worker.isAlive(), "the refresh did not end");
        assertTrue(flag.get(), "the interrupt flag is kept");
    }

    // As the documented token provider does: the refresh is on a thread of its own, and a caller only waits for it.
    @Test
    void anOrderWhoseThreadIsInterruptedWhileItWaitsForTheTokenIsNotSent() throws Exception {
        CountDownLatch waiting = new CountDownLatch(1);
        CountDownLatch answered = new CountDownLatch(1);
        FutureTask<String> refresh = new FutureTask<>(() -> {
            answered.await(30, TimeUnit.SECONDS);
            return "a2";
        });
        new Thread(refresh).start();
        FakeHttpClient http = new FakeHttpClient().answer(200, "{}");
        TradersPostClient client = TradersPostClient.builder().baseUrl("http://localhost").httpClient(http).tokenProvider(() -> {
            waiting.countDown();
            try {
                return refresh.get();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for the token.");
            } catch (ExecutionException failed) {
                throw new IllegalStateException(failed);
            }
        }).build();
        AtomicBoolean refused = new AtomicBoolean();
        Thread worker = new Thread(() -> {
            try {
                client.orders().create("3f8e2a10-aaaa-4bbb-8ccc-0123456789ab", new CreateOrderInput()).execute();
            } catch (TradersPostException ended) {
                refused.set(!ended.isOutcomeUnknown());
            }
        });
        worker.start();
        assertTrue(waiting.await(30, TimeUnit.SECONDS));

        worker.interrupt();
        worker.join(5_000);
        answered.countDown();

        assertFalse(worker.isAlive());
        assertTrue(refused.get());
        assertEquals(0, http.requests.size());
        assertEquals("a2", refresh.get(5, TimeUnit.SECONDS));
    }
}
