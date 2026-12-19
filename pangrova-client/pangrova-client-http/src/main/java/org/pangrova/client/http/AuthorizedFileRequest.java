package org.pangrova.client.http;

import org.pangrova.client.http.enums.HttpExchangePurpose;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;

/** Private exact signed Worker receipt; never returned to application code or logged. */
record AuthorizedFileRequest(URI origin, String descriptor, String signature, Instant expiresAt) {
    Duration remaining(Duration timeout) {
        Duration left = Duration.between(Instant.now(), expiresAt);
        if (left.isZero() || left.isNegative()) throw BoundedHttpExchange.timeout(HttpExchangePurpose.FILE);
        return left.compareTo(timeout) < 0 ? left : timeout;
    }

    @Override
    public String toString() {
        return "AuthorizedFileRequest[redacted]";
    }
}
