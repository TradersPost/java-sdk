import io.traderspost.ApiException;
import io.traderspost.TradersPostClient;
import io.traderspost.model.Strategy;

public class Main {
    public static void main(String[] args) throws ApiException {
        var client = new TradersPostClient(System.getenv("TRADERSPOST_TOKEN"));

        var strategies = client.strategies()
            .list(true, null, null, null, null, null, null, null, null, null, null, null);

        for (Strategy strategy : strategies.getData()) {
            System.out.println(strategy.getName());
        }
    }
}
