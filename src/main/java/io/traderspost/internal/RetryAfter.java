package io.traderspost.internal;

import java.net.http.HttpHeaders;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;

/** The {@code Retry-After} of an answer, read the same way for a call and for the upgrade of a stream. Not API. */
public final class RetryAfter {
    private RetryAfter() {
    }

    /** The longest wait taken from a {@code Retry-After} header, in seconds (ten years): a larger one is cut to it. */
    private static final long MAX_RETRY_AFTER_SECONDS = 315360000L;

    /** The {@code Retry-After} header, in seconds or as a date, at most ten years; null when absent, negative or unreadable. */
    public static Duration of(HttpHeaders headers) {
        String value = headers == null ? null : headers.firstValue("Retry-After").orElse(null);
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        if (trimmed.matches("[0-9]+")) {
            // Digits only: a number of any length is a number of seconds, never a parse error or an overflow.
            return trimmed.length() > 10 ? Duration.ofSeconds(MAX_RETRY_AFTER_SECONDS) : Duration.ofSeconds(Math.min(Long.parseLong(trimmed), MAX_RETRY_AFTER_SECONDS));
        }
        try {
            Duration wait = Duration.between(ZonedDateTime.now(), ZonedDateTime.parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME));
            if (wait.isNegative()) {
                return Duration.ZERO;
            }
            return wait.getSeconds() > MAX_RETRY_AFTER_SECONDS ? Duration.ofSeconds(MAX_RETRY_AFTER_SECONDS) : wait;
        } catch (RuntimeException notADate) {
            return null;
        }
    }
}
