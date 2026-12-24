package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConnectionException;
import io.traderspost.model.StreamingEndpoint;
import io.traderspost.model.StreamingEndpoints;
import io.traderspost.model.StreamingSession;
import io.traderspost.stream.StreamSession;
import io.traderspost.stream.StreamSubscription;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;

/**
 * The other environments (development, staging): only on request. The test run sets {@code TRADERSPOST_BASE_URL} and
 * {@code TRADERSPOST_GATEWAY_URL} on purpose: the plain builder ignores them and {@code fromEnvironment()} honours them.
 */
@ResourceLock(value = "stream-threads", mode = ResourceAccessMode.READ)
class EnvironmentTest {
    private static String session() throws Exception {
        return new ObjectMapper().findAndRegisterModules().writeValueAsString(new StreamingSession().subprotocol("traderspost.v1").endpoints(new StreamingEndpoints()
            .market(new StreamingEndpoint().url("wss://stream.test/stream/market").ticket("m"))
            .trading(new StreamingEndpoint().url("wss://stream.test/stream/trading").ticket("t"))));
    }

    // The session is held only for its close(), which ends the fake connection.
    @SuppressWarnings("try")
    private static String gatewayOf(TradersPostClient client) throws Exception {
        FakeStreamConnector connector = new FakeStreamConnector();
        connector.hello = "{\"type\":\"hello\",\"ts\":\"2026-01-02T15:04:06Z\",\"protocol\":\"traderspost.stream.v1\",\"session_id\":\"s\",\"expires_at\":\"2099-01-01T00:00:00Z\",\"heartbeat_interval_ms\":25000}";
        try (StreamSession stream = client.stream().connector(connector).subscribe(StreamSubscription.quotes("AAPL")).open()) {
            return connector.awaitConnection(0).url.toString();
        }
    }

    @Test
    void theRunSetsTheVariablesOnPurposeAndThePlainBuilderIgnoresThem() throws Exception {
        assertEquals("http://127.0.0.1:1", System.getenv("TRADERSPOST_BASE_URL"));
        assertEquals("wss://environment-gateway.invalid", System.getenv("TRADERSPOST_GATEWAY_URL"));
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"name\":\"Fake\"}").answer(201, session());

        TradersPostClient plain = TradersPostClient.builder().token("t").httpClient(http).build();
        plain.account().get();

        assertEquals("api.traderspost.io", http.requests.get(0).uri().getHost());
        assertEquals("wss://stream.test/stream/market", gatewayOf(plain));
    }

    @Test
    void fromEnvironmentReadsTheTokenTheBaseUrlAndTheGateway() throws Exception {
        TradersPostConnectionException refused = assertThrows(TradersPostConnectionException.class, () -> TradersPostClient.fromEnvironment().token("t").build().account().get());
        assertEquals(true, refused.getMessage().contains("127.0.0.1"), refused.getMessage());

        FakeHttpClient http = new FakeHttpClient().answer(201, session());
        assertEquals("wss://environment-gateway.invalid/stream/market", gatewayOf(TradersPostClient.fromEnvironment().token("t").baseUrl("http://localhost").httpClient(http).build()));
    }

    @Test
    void whatYouSetOnTheBuilderWinsOverTheVariable() throws Exception {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"name\":\"Fake\"}").answer(201, session());
        TradersPostClient client = TradersPostClient.fromEnvironment().token("t").baseUrl("http://localhost").gatewayUrl("wss://mine.test").httpClient(http).build();

        client.account().get();

        assertEquals("localhost", http.requests.get(0).uri().getHost());
        assertEquals("wss://mine.test/stream/market", gatewayOf(client));
    }
}
