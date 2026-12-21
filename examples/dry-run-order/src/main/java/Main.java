import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostValidationException;
import io.traderspost.model.CreateOrderInput;
import io.traderspost.model.FieldError;
import io.traderspost.model.OrderSide;
import io.traderspost.model.OrderType;

public class Main {
    public static void main(String[] args) {
        var client = TradersPostClient.builder()
            .token(System.getenv("TRADERSPOST_TOKEN"))
            .build();

        // The connection account the order would go to.
        String account = System.getenv("TRADERSPOST_CONNECTION_ACCOUNT_ID");
        var order = new CreateOrderInput().symbol("AAPL").side(OrderSide.BUY).orderType(OrderType.MARKET).quantity("1");

        try {
            // A dry run: nothing is sent to the broker, and it takes no idempotency key.
            var plan = client.orders().previewCreate(account, order).execute();
            System.out.println(plan.getMode() + " warnings: " + plan.getWarnings() + " blocked by: " + plan.getBlockedBy());
        } catch (TradersPostValidationException error) {
            for (FieldError field : error.getErrors()) {
                System.out.println(field.getField() + ": " + field.getMessage());
            }
        } catch (TradersPostException error) {
            // The status, the code and the request id are there when the API answered.
            System.out.println(error.getStatus() + " " + error.getCode() + " " + error.getRequestId());
            throw error;
        }
    }
}
