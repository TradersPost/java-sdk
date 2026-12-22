package io.traderspost.stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.traderspost.internal.ApiClient;
import io.traderspost.model.Order;
import io.traderspost.model.Quote;
import io.traderspost.model.StreamChannel;
import io.traderspost.model.TradingMode;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

/** Reads one JSON message of the stream into an event. It never throws: what it cannot read is an {@link StreamEvent.Unknown}. */
final class StreamParser {
    private static final ObjectMapper MAPPER = ApiClient.createDefaultObjectMapper();

    private StreamParser() {
    }

    static StreamEvent parse(StreamEndpoint endpoint, String text) {
        JsonNode json;
        try {
            json = MAPPER.readTree(text);
        } catch (java.io.IOException | RuntimeException notJson) {
            return new StreamEvent.Unknown(endpoint, "", text, null);
        }
        String type = json == null ? "" : json.path("type").asText("");
        OffsetDateTime ts = time(json, "ts");
        try {
            StreamEvent event = known(endpoint, type, text, json, ts);
            return event != null ? event : new StreamEvent.Unknown(endpoint, type, text, ts);
        } catch (java.io.IOException | RuntimeException unreadable) {
            return new StreamEvent.Unknown(endpoint, type, text, ts);
        }
    }

    private static StreamEvent known(StreamEndpoint endpoint, String type, String raw, JsonNode json, OffsetDateTime ts) throws java.io.IOException {
        if (!complete(type, json)) {
            return null;
        }
        switch (type) {
            case "hello":
                return new StreamEvent.Hello(endpoint, raw, ts, json.path("session_id").asText(null), time(json, "expires_at"), json.path("heartbeat_interval_ms").asLong(25000));
            case "quote":
                return new StreamEvent.QuoteUpdate(endpoint, raw, ts, strings(json.path("subscriptions")), source(json.path("source")), MAPPER.treeToValue(json.path("data"), Quote.class));
            case "order":
                JsonNode fill = json.path("fill");
                return new StreamEvent.OrderUpdate(endpoint, raw, ts, strings(json.path("subscriptions")), source(json), json.path("seq").asLong(), json.path("event").asText(null),
                    MAPPER.treeToValue(json.path("data"), Order.class), fill.isObject() ? new StreamFill(text(fill, "execution_id"), text(fill, "quantity"), text(fill, "price")) : null);
            case "position":
                return new StreamEvent.PositionUpdate(endpoint, raw, ts, strings(json.path("subscriptions")), source(json), json.path("seq").asLong(), change(json.path("data")));
            case "snapshot":
                return snapshot(endpoint, raw, json, ts);
            case "account.status":
                return new StreamEvent.AccountStatus(endpoint, raw, ts, source(json), StreamChannel.fromValue(json.path("channel").asText(null)), StreamState.fromValue(json.path("state").asText(null)), text(json, "reason"));
            case "source.status":
                return new StreamEvent.SourceStatus(endpoint, raw, ts, text(json, "source"), StreamChannel.fromValue(json.path("channel").asText(null)), StreamState.fromValue(json.path("state").asText(null)), text(json, "reason"));
            case "subscribed":
            case "unsubscribed":
            case "modified":
            case "reauthorized":
            case "pong":
                return new StreamEvent.Acknowledgement(endpoint, StreamMessageType.fromValue(type), raw, ts, text(json, "id"), text(json, "subscription_id"), time(json, "expires_at"), rejected(json.path("rejected_symbols")));
            case "error":
                return new StreamEvent.ErrorMessage(endpoint, raw, ts, text(json, "id"), text(json, "code"), text(json, "message"));
            case "goodbye":
                return new StreamEvent.Goodbye(endpoint, raw, ts, text(json, "reason"), json.hasNonNull("reconnect_after_ms") ? json.get("reconnect_after_ms").asLong() : null);
            case "access.changed":
                return new StreamEvent.AccessChanged(endpoint, raw, ts, json.path("grant_version").asLong());
            default:
                return null;
        }
    }

    /**
     * Whether the message has what the protocol guarantees of its type. One that lacks it is kept as an {@link StreamEvent.Unknown}
     * with its raw JSON, so the accessors documented as never null never answer null.
     */
    private static boolean complete(String type, JsonNode json) {
        switch (type) {
            case "hello":
                return json.hasNonNull("session_id") && json.hasNonNull("expires_at");
            case "quote":
                return json.path("data").isObject() && json.path("source").isObject();
            case "order":
                return json.path("data").isObject() && !json.path("data").isEmpty() && json.hasNonNull("connection_account_id") && json.hasNonNull("event");
            case "position":
                return json.path("data").isObject() && json.path("data").hasNonNull("symbol") && json.path("data").hasNonNull("side") && json.path("data").hasNonNull("quantity") && json.hasNonNull("connection_account_id");
            case "snapshot":
                return json.path("data").isArray() && json.hasNonNull("connection_account_id") && json.hasNonNull("stream") && json.hasNonNull("subscription_id") && json.hasNonNull("as_of") && json.hasNonNull("reason");
            case "account.status":
                return json.hasNonNull("connection_account_id") && json.hasNonNull("channel") && json.hasNonNull("state");
            case "source.status":
                return json.hasNonNull("source") && json.hasNonNull("channel") && json.hasNonNull("state");
            case "error":
                return json.hasNonNull("code") && json.hasNonNull("message");
            case "goodbye":
                return json.hasNonNull("reason");
            default:
                return true;
        }
    }

    private static StreamEvent snapshot(StreamEndpoint endpoint, String raw, JsonNode json, OffsetDateTime ts) throws java.io.IOException {
        String stream = json.path("stream").asText("");
        List<Order> orders = new ArrayList<>();
        List<StreamPosition> positions = new ArrayList<>();
        for (JsonNode item : json.path("data")) {
            if (stream.equals("orders")) {
                orders.add(MAPPER.treeToValue(item, Order.class));
            } else {
                positions.add(new StreamPosition(text(item, "symbol"), text(item, "asset_class"), text(item, "side"), text(item, "quantity"), text(item, "average_entry_price"), text(item, "unrealized_pl"), text(item, "market_value"), text(item, "current_price"), text(item, "underlying_symbol"), text(item, "strike_price"), text(item, "option_type"), text(item, "expiration_date")));
            }
        }
        return new StreamEvent.Snapshot(endpoint, raw, ts, text(json, "subscription_id"), source(json), stream, json.path("seq").asLong(), time(json, "as_of"), text(json, "reason"), json.path("part").asInt(1), json.path("parts").asInt(1), orders, positions);
    }

    private static PositionChange change(JsonNode data) {
        return new PositionChange(text(data, "symbol"), text(data, "asset_class"), text(data, "side"), text(data, "quantity"), data.path("closed").asBoolean(false), text(data, "average_entry_price"));
    }

    private static StreamSource source(JsonNode node) {
        return new StreamSource(text(node, "connection_account_id"), node.hasNonNull("mode") ? TradingMode.fromValue(node.get("mode").asText()) : null, text(node, "broker_slug"), text(node, "platform_broker_slug"), text(node, "source"));
    }

    private static List<RejectedSymbol> rejected(JsonNode array) {
        List<RejectedSymbol> symbols = new ArrayList<>();
        for (JsonNode entry : array) {
            symbols.add(new RejectedSymbol(text(entry, "symbol"), text(entry, "code")));
        }
        return symbols;
    }

    private static String text(JsonNode node, String name) {
        return node.hasNonNull(name) ? node.get(name).asText() : null;
    }

    private static OffsetDateTime time(JsonNode node, String name) {
        String text = node == null ? null : text(node, name);
        try {
            return text == null ? null : OffsetDateTime.parse(text);
        } catch (RuntimeException notATime) {
            return null;
        }
    }

    private static List<String> strings(JsonNode array) {
        List<String> values = new ArrayList<>();
        for (JsonNode item : array) {
            values.add(item.asText());
        }
        return values;
    }
}
