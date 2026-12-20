package io.traderspost.stream;

import io.traderspost.model.StreamingSession;
import java.time.Duration;
import java.util.function.DoubleSupplier;
import java.util.function.Supplier;

/** The settings of one stream, as the builder made them. */
final class StreamConfig {
    Supplier<StreamingSession> sessions;
    WebSocketConnector connector;
    StreamClock clock = StreamClock.system();
    DoubleSupplier random = Math::random;
    Duration pingEvery = Duration.ofSeconds(20);
    Duration silenceLimit = Duration.ofSeconds(60);
    Duration renewLead = Duration.ofMinutes(3);
    Duration backoffBase = Duration.ofSeconds(1);
    Duration backoffMax = Duration.ofSeconds(30);
    Duration jitter = Duration.ofSeconds(1);
    Duration stableAfter = Duration.ofSeconds(30);
    Duration connectTimeout = Duration.ofSeconds(10);
    Duration closeTimeout = Duration.ofSeconds(5);
    boolean reconnectWhenReplaced;
    int queueCapacity = 1000;
    Overflow overflow = Overflow.BLOCK;
}
