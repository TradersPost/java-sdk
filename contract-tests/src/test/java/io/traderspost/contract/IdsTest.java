package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.traderspost.TradersPostClient;
import io.traderspost.model.Strategy;
import java.net.URI;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Ids are text in the models and a parameter takes the text or a {@code java.util.UUID}: both send the same lowercase hyphenated id. */
class IdsTest {
    private static final String ID = "9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26";

    private static TradersPostClient client(FakeHttpClient http) {
        return TradersPostClient.builder().token("t").baseUrl("http://localhost").httpClient(http).build();
    }

    private static URI last(FakeHttpClient http) {
        return http.requests.get(http.requests.size() - 1).uri();
    }

    @Test
    void aPathIdTakesTheTextOrAUuidAndSendsTheSame() {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"name\":\"Momentum\"}");

        client(http).strategies().get(ID);
        client(http).strategies().get(UUID.fromString(ID.toUpperCase()));

        assertEquals("http://localhost/v1/strategies/" + ID, http.requests.get(0).uri().toString());
        assertEquals(http.requests.get(0).uri(), http.requests.get(1).uri(), "a UUID is sent lowercase and hyphenated");
    }

    @Test
    void theIdOfAModelCanBePassedBackAsItIs() {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"data\":[{\"id\":\"" + ID + "\",\"name\":\"Momentum\"}]}").answer(200, "{\"name\":\"Momentum\"}");
        TradersPostClient client = client(http);

        Strategy strategy = client.strategies().list().execute().getData().get(0);
        client.strategies().get(strategy.getId());

        assertEquals("http://localhost/v1/strategies/" + ID, last(http).toString());
    }

    @Test
    void aWriteTakesAUuidToo() {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{}");

        try {
            client(http).strategies().enable(UUID.fromString(ID)).execute();
        } catch (RuntimeException unreadable) {
            // the answer is not a result; the request is what is looked at
        }

        assertEquals(true, last(http).getPath().startsWith("/v1/strategies/" + ID));
    }

    @Test
    void aFilterTakesAUuidToo() {
        FakeHttpClient http = new FakeHttpClient().answer(200, "{\"data\":[]}").answer(200, "{\"data\":[]}");

        client(http).signals().list().strategyId(ID).execute();
        client(http).signals().list().strategyId(UUID.fromString(ID)).execute();

        assertEquals(http.requests.get(0).uri(), http.requests.get(1).uri());
        assertEquals(true, http.requests.get(0).uri().getQuery().contains("strategy_id=" + ID));
    }
}
