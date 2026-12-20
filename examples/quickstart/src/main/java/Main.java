import io.traderspost.TradersPostClient;
import io.traderspost.model.Strategy;
import io.traderspost.stream.StreamEvent;
import io.traderspost.stream.StreamSession;

public class Main {
    public static void main(String[] args) {
        var client = TradersPostClient.builder()
            .token(System.getenv("TRADERSPOST_TOKEN"))
            .build();

        var strategies = client.strategies()
            .list()
            .owned(true)
            .execute();

        for (Strategy strategy : strategies.getData()) {
            System.out.println(strategy.getName());
        }

        // Live quotes over a WebSocket (the token needs the stream:market scope). The client opens the sessions, subscribes,
        // pings and reconnects by itself; close it when you are done.
        try (StreamSession stream = client.stream().quotes("AAPL", "MSFT").open()) {
            int seen = 0;
            for (StreamEvent event : stream) {
                if (event instanceof StreamEvent.QuoteUpdate) {
                    var quote = ((StreamEvent.QuoteUpdate) event).getQuote();
                    System.out.println(quote.getSymbol() + " " + quote.getBid() + " / " + quote.getAsk());
                    if (++seen == 5) {
                        break;
                    }
                }
            }
        }
    }
}
