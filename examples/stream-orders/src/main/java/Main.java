import io.traderspost.TradersPostClient;
import io.traderspost.stream.StreamEvent;
import io.traderspost.stream.StreamSession;

public class Main {
    public static void main(String[] args) {
        // The token is read from TRADERSPOST_TOKEN and needs the stream:trading scope.
        var client = TradersPostClient.builder()
            .token(System.getenv("TRADERSPOST_TOKEN"))
            .build();

        // Orders and positions arrive on the trading endpoint: a snapshot first, then each change as it happens.
        try (StreamSession stream = client.stream().ordersAndPositions().open()) {
            for (StreamEvent event : stream) {
                if (event instanceof StreamEvent.Snapshot) {
                    var snapshot = (StreamEvent.Snapshot) event;
                    System.out.println("snapshot of " + snapshot.getOrders().size() + " orders and " + snapshot.getPositions().size() + " positions");
                } else if (event instanceof StreamEvent.OrderUpdate) {
                    var update = (StreamEvent.OrderUpdate) event;
                    System.out.println(update.getEvent() + " " + update.getOrder().getSymbol() + " " + update.getOrder().getStatus());
                } else if (event instanceof StreamEvent.PositionUpdate) {
                    var position = ((StreamEvent.PositionUpdate) event).getPosition();
                    System.out.println("position " + position.getSymbol() + " " + position.getQuantity());
                } else if (event instanceof StreamEvent.Reconnecting) {
                    // The stream reconnects by itself and sends a new snapshot: replace what you hold.
                    System.out.println("reconnecting in " + ((StreamEvent.Reconnecting) event).getDelay());
                } else if (event instanceof StreamEvent.Ended) {
                    var ended = (StreamEvent.Ended) event;
                    System.out.println("the stream ended: " + ended.getCode() + " " + ended.getReason());
                }
            }
        }
    }
}
