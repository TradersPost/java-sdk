package io.traderspost.stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

/**
 * What a stream asks the API for: the quotes of some symbols (on the market endpoint), or the orders and positions of your accounts
 * (on the trading endpoint). The client sends it after the {@code hello} of every socket, and again after every reconnect.
 */
public final class StreamSubscription {
    private static final ObjectMapper JSON = new ObjectMapper();

    private final StreamEndpoint endpoint;
    private final List<String> channels;
    private final List<String> symbols;
    private final List<String> sources;
    private final List<String> accounts;
    private final Integer minIntervalMs;

    private StreamSubscription(StreamEndpoint endpoint, List<String> channels, List<String> symbols, List<String> sources, List<String> accounts, Integer minIntervalMs) {
        this.endpoint = endpoint;
        this.channels = channels;
        this.symbols = symbols;
        this.sources = sources;
        this.accounts = accounts;
        this.minIntervalMs = minIntervalMs;
    }

    /**
     * The quotes of these symbols, from every account that can stream them (up to the limits of your plan).
     *
     * @param symbols the symbols, in the spellings of the REST routes ({@code AAPL}, {@code BTC-USD}, {@code ESZ2026})
     * @return the subscription
     */
    public static StreamSubscription quotes(String... symbols) {
        return quotes(Arrays.asList(symbols));
    }

    /**
     * The quotes of these symbols.
     *
     * @param symbols the symbols
     * @return the subscription
     */
    public static StreamSubscription quotes(Collection<String> symbols) {
        return new StreamSubscription(StreamEndpoint.MARKET, Collections.singletonList("quotes"), new ArrayList<>(symbols), Collections.<String>emptyList(), Collections.<String>emptyList(), null);
    }

    /**
     * The orders and the positions of all your accounts, including accounts connected later.
     *
     * @return the subscription
     */
    public static StreamSubscription ordersAndPositions() {
        return new StreamSubscription(StreamEndpoint.TRADING, Arrays.asList("orders", "positions"), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), null);
    }

    /**
     * The orders of all your accounts.
     *
     * @return the subscription
     */
    public static StreamSubscription orders() {
        return new StreamSubscription(StreamEndpoint.TRADING, Collections.singletonList("orders"), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), null);
    }

    /**
     * The positions of all your accounts.
     *
     * @return the subscription
     */
    public static StreamSubscription positions() {
        return new StreamSubscription(StreamEndpoint.TRADING, Collections.singletonList("positions"), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), null);
    }

    /**
     * Takes the quotes from these market data feeds of TradersPost ({@code massive}, {@code traderspost}; the {@code hello} of the market
     * socket lists them) too, or instead of an account's. Naming only sources leaves the accounts empty, so this works with no account
     * at all: the quotes arrive with {@link StreamSource#getSource()} set and no account. (A TradersPost Paper account streams quotes itself, tagged
     * with its own id, so it needs no source.)
     *
     * @param sources the ids of the feeds
     * @return a copy of this subscription that also names them
     */
    public StreamSubscription sources(String... sources) {
        return new StreamSubscription(endpoint, channels, symbols, Arrays.asList(sources), accounts, minIntervalMs);
    }

    /**
     * Narrows the subscription to some connection accounts (by their ids) instead of all of them.
     *
     * @param connectionAccountIds the ids
     * @return a copy of this subscription that names them
     */
    public StreamSubscription accounts(String... connectionAccountIds) {
        return new StreamSubscription(endpoint, channels, symbols, sources, Arrays.asList(connectionAccountIds), minIntervalMs);
    }

    /**
     * Asks for at most one quote per symbol in this many milliseconds (0 to 60000), so a slow consumer is not flooded.
     *
     * @param milliseconds the interval
     * @return a copy of this subscription that asks for it
     */
    public StreamSubscription minIntervalMs(int milliseconds) {
        return new StreamSubscription(endpoint, channels, symbols, sources, accounts, milliseconds);
    }

    /**
     * The endpoint that carries what this asks for.
     *
     * @return the endpoint
     */
    public StreamEndpoint getEndpoint() {
        return endpoint;
    }

    /** What it asks for, to name it in a message. */
    String describe() {
        return String.join(" and ", channels) + (symbols.isEmpty() ? "" : " " + String.join(", ", symbols));
    }

    /** The JSON of the subscribe command with this id. */
    String command(String id) {
        ObjectNode command = JSON.createObjectNode();
        command.put("op", "subscribe");
        command.put("id", id);
        array(command.putArray("channels"), channels);
        if (!symbols.isEmpty()) {
            array(command.putArray("symbols"), symbols);
        }
        if (!sources.isEmpty()) {
            array(command.putArray("sources"), sources);
        }
        if (!accounts.isEmpty()) {
            ArrayNode list = command.putArray("accounts");
            for (String account : accounts) {
                list.addObject().put("connection_account_id", account);
            }
        }
        if (minIntervalMs != null) {
            command.put("min_interval_ms", minIntervalMs);
        }
        return command.toString();
    }

    private static void array(ArrayNode into, List<String> values) {
        for (String value : values) {
            into.add(value);
        }
    }
}
