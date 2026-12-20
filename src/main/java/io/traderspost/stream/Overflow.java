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
     * Keep reading and drop the oldest event that is waiting. Nothing backs up, and {@link StreamSession#getDroppedEvents()} counts
     * what was dropped. A dropped order or position event is a gap: the next snapshot (or a {@code resync}) repairs it.
     */
    DROP_OLDEST
}
