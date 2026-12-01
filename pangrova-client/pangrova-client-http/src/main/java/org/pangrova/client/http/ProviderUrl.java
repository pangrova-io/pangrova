package org.pangrova.client.http;

import java.net.URI;
import java.time.Instant;
import java.util.Objects;

/** Explicit bearer delivery receipt; the URL is sensitive and is never followed by the SDK. */
public record ProviderUrl(URI uri, FileLocation location, Mode mode, Instant expiresAt) {
    public static final int DEFAULT_TTL_SECONDS = 120;
    public static final int MAX_TTL_SECONDS = 7 * 24 * 60 * 60;
    private static final int MAX_PORT = 65_535;

    public enum Mode {
        READ("presigned-read"), WRITE("presigned-write");

        private final String wire;

        Mode(String wire) {
            this.wire = wire;
        }

        String wire() {
            return wire;
        }
    }

    public ProviderUrl {
        Objects.requireNonNull(uri, "Provider URL");
        Objects.requireNonNull(location, "FILE location");
        Objects.requireNonNull(mode, "Provider URL mode");
        Objects.requireNonNull(expiresAt, "Provider URL expiry");
        if (!"https".equalsIgnoreCase(uri.getScheme()) || uri.getHost() == null || uri.getRawUserInfo() != null
                || uri.getRawFragment() != null || uri.getPort() == 0 || uri.getPort() > MAX_PORT) {
            throw new IllegalArgumentException("Invalid provider URL receipt");
        }
    }

    @Override
    public String toString() {
        return "ProviderUrl[location=" + location + ", mode=" + mode + ", expiresAt=" + expiresAt + "]";
    }
}
