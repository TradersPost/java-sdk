package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostNotFoundException;
import org.junit.jupiter.api.Test;

/** An answer is UTF-8 whatever the platform's charset is: the build also runs this class with {@code -Dfile.encoding=windows-1252}. */
class CharsetTest {
    private static TradersPostClient client(FakeHttpClient http) {
        return TradersPostClient.builder().token("t").baseUrl("http://localhost").httpClient(http).build();
    }

    @Test
    void anAnswerAndAnErrorKeepTheirCharacters() {
        FakeHttpClient http = new FakeHttpClient()
            .answer(200, "{\"name\":\"Ren\u00e9 \u2603\"}")
            .answer(404, "{\"title\":\"Not found\",\"status\":404,\"code\":\"not_found\",\"detail\":\"Ren\u00e9 \u2603\"}");
        TradersPostClient client = client(http);

        assertEquals("Ren\u00e9 \u2603", client.account().get().getName());
        TradersPostNotFoundException missing = assertThrows(TradersPostNotFoundException.class, () -> client.account().get());
        assertTrue(missing.getMessage().contains("Ren\u00e9 \u2603"), missing.getMessage());
    }
}
