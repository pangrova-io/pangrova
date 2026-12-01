package org.pangrova.client.http;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/** Explicit FILE Worker origins and independent TLS/read budget; never inherits Coordinator credentials. */
public record FileTransportConfig(
        Set<URI> workerOrigins, Duration timeout, int chunkBytes, Path rootCaPath, boolean allowPlainHttp) {
    private static final int MAX_CHUNK_BYTES = 8 * 1024 * 1024;
    private static final int DEFAULT_CHUNK_BYTES = 1024 * 1024;
    private static final long DEFAULT_TIMEOUT_SECONDS = 30;
    private static final int HTTPS_PORT = 443;
    private static final int HTTP_PORT = 80;
    private static final int MAX_PORT = 65_535;

    public FileTransportConfig {
        Objects.requireNonNull(workerOrigins, "FILE Worker origins");
        Objects.requireNonNull(timeout, "FILE timeout");
        if (workerOrigins.isEmpty() || timeout.isZero() || timeout.isNegative()
                || chunkBytes < 1 || chunkBytes > MAX_CHUNK_BYTES
                || (rootCaPath != null && (rootCaPath.toString().isBlank() || allowPlainHttp))) {
            throw invalid();
        }
        try {
            timeout.toNanos();
        } catch (ArithmeticException overflow) {
            throw invalid();
        }
        workerOrigins = workerOrigins.stream().map(origin -> canonicalOrigin(origin, allowPlainHttp))
                .collect(Collectors.toUnmodifiableSet());
    }

    /** HTTPS using system trust and the default bounded control/read budget. */
    public static FileTransportConfig secure(Set<URI> workerOrigins) {
        return new FileTransportConfig(workerOrigins, Duration.ofSeconds(DEFAULT_TIMEOUT_SECONDS),
                DEFAULT_CHUNK_BYTES, null, false);
    }

    @Override
    public Set<URI> workerOrigins() {
        return Set.copyOf(workerOrigins);
    }

    URI approvedOrigin(URI supplied) {
        URI canonical = canonicalOrigin(supplied, allowPlainHttp);
        if (!workerOrigins.contains(canonical)) throw invalid();
        return canonical;
    }

    static URI canonicalOrigin(URI origin, boolean allowPlainHttp) {
        if (!isOriginShape(origin)) throw invalid();
        String scheme = origin.getScheme().toLowerCase(Locale.ROOT);
        if (!scheme.equals("https") && !(allowPlainHttp && scheme.equals("http"))) throw invalid();
        int port = origin.getPort();
        if (port < 0) port = scheme.equals("https") ? HTTPS_PORT : HTTP_PORT;
        if (port == 0 || port > MAX_PORT) throw invalid();
        try {
            return new URI(scheme, null, origin.getHost().toLowerCase(Locale.ROOT), port, null, null, null);
        } catch (URISyntaxException invalidOrigin) {
            throw invalid();
        }
    }

    private static boolean isOriginShape(URI origin) {
        return origin != null && origin.getScheme() != null && origin.getHost() != null
                && origin.getRawUserInfo() == null && origin.getRawQuery() == null && origin.getRawFragment() == null
                && (origin.getRawPath().isEmpty() || origin.getRawPath().equals("/"));
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid explicit FILE Worker transport configuration");
    }
}
