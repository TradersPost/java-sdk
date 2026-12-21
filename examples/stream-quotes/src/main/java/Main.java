import io.traderspost.TradersPostClient;
import io.traderspost.stream.StreamEvent;
import io.traderspost.stream.StreamSession;

public class Main {
    public static void main(String[] args) {
        // The token is read from TRADERSPOST_TOKEN and needs the stream:market scope.
        var client = TradersPostClient.builder()
            .token(System.getenv("TRADERSPOST_TOKEN"))
            .build();

        // The client opens the session, connects, subscribes, pings and reconnects by itself; leaving the try closes it.
        try (StreamSession stream = client.stream().quotes("AAPL", "MSFT").open()) {
            for (StreamEvent event : stream) {
                if (event instanceof StreamEvent.QuoteUpdate) {
                    var quote = ((StreamEvent.QuoteUpdate) event).getQuote();
                    System.out.println(quote.getSymbol() + " " + quote.getBid() + " / " + quote.getAsk());
                } else if (event instanceof StreamEvent.Reconnecting) {
                    System.out.println("reconnecting in " + ((StreamEvent.Reconnecting) event).getDelay());
                } else if (event instanceof StreamEvent.Ended) {
                    // A refusal that repeating cannot change: the token lost its scope, or a newer connection replaced this one.
                    var ended = (StreamEvent.Ended) event;
                    System.out.println("the stream ended: " + ended.getCode() + " " + ended.getReason());
                }
            }
        }
    }
}
