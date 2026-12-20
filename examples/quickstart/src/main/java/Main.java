import io.traderspost.TradersPostClient;
import io.traderspost.model.Strategy;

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
    }
}
