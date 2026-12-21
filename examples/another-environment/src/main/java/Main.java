import io.traderspost.TradersPostClient;

public class Main {
    public static void main(String[] args) {
        // 1. Options: the address of the API, and the address of the stream gateway
        var client = TradersPostClient.builder()
            .token("test-token")
            .baseUrl("https://api.dev.example")
            .gatewayUrl("wss://gateway.dev.example")    // default: the address the streaming session names
            .build();

        // 2. fromEnvironment(): reads TRADERSPOST_TOKEN, TRADERSPOST_BASE_URL and TRADERSPOST_GATEWAY_URL, and nothing else, when you call it
        var fromTheEnvironment = TradersPostClient.fromEnvironment().build();
        var overridden = TradersPostClient.fromEnvironment().baseUrl("https://api.dev.example").build();   // what you set wins

        System.out.println(client.account().get().getName());
        System.out.println(fromTheEnvironment.account().get().getName());
        System.out.println(overridden.account().get().getName());
    }
}
