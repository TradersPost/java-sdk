package io.traderspost.stream;

/** What a stream does when the events pile up faster than the program takes them. */
public enum Overflow {
    /**
     * Stop reading from the socket until there is room (the default). The unread data backs up in the network and the server notices:
     * it sends only the latest quote of each symbol, and about 2 MiB behind it closes the socket with {@code 4509}, which the client
     * answers by reconnecting and recovering from the snapshots. No event is lost by the SDK. A socket that is not read is not
     * answered either, so a consumer that stays stuck costs a reconnect.
     */
    BLOCK,
    /**
     * Keep reading and drop the oldest quote that is waiting; {@link StreamSession#getDroppedEvents()} counts what was dropped.
     * Nothing else is ever dropped: with no quote waiting the socket is not read until there is room, as with {@link #BLOCK}.
     */
    DROP_OLDEST
}
