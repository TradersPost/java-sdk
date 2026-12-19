import io.traderspost.ApiClient;
import io.traderspost.ApiException;
import io.traderspost.TradersPost;
import io.traderspost.api.StrategiesApi;
import io.traderspost.model.Strategy;

public class Main {
    public static void main(String[] args) throws ApiException {
        ApiClient client = TradersPost.client(System.getenv("TRADERSPOST_TOKEN"));

        var strategies = new StrategiesApi(client)
            .strategiesList(true, null, null, null, null, null, null, null, null, null, null, null);

        for (Strategy strategy : strategies.getData()) {
            System.out.println(strategy.getName());
        }
    }
}
