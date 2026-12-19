import io.traderspost.generated.ApiClient;
import io.traderspost.generated.ApiException;
import io.traderspost.generated.api.StrategiesApi;
import io.traderspost.generated.model.Strategy;

public class Main {
    public static void main(String[] args) throws ApiException {
        ApiClient client = new ApiClient()
            .setRequestInterceptor(request -> request.header("Authorization", "Bearer " + System.getenv("TRADERSPOST_TOKEN")));

        var strategies = new StrategiesApi(client)
            .strategiesList(true, null, null, null, null, null, null, null, null, null, null, null);

        for (Strategy strategy : strategies.getData()) {
            System.out.println(strategy.getName());
        }
    }
}
