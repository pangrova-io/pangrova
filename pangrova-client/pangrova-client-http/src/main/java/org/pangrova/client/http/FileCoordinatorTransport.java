package org.pangrova.client.http;

import org.pangrova.client.http.file.FileSpace;
import org.pangrova.client.http.file.FileLocation;
import org.pangrova.client.http.constants.HttpStatusCodes;
import org.pangrova.client.http.enums.HttpExchangePurpose;
import org.pangrova.client.http.enums.ProviderUrlMode;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

/** Borrows the existing Coordinator authentication and owner for one bounded, non-replayed FILE control request. */
final class FileCoordinatorTransport {
    private final EndpointSelector routing;
    private final RetryableHttpExecutor executor;
    private final Duration timeout;
    private final Consumer<HttpRequest.Builder> headers;
    private final FileTransportConfig config;

    FileCoordinatorTransport(EndpointSelector routing, RetryableHttpExecutor executor, Duration timeout,
            Consumer<HttpRequest.Builder> headers, FileTransportConfig config) {
        this.routing = Objects.requireNonNull(routing);
        this.executor = Objects.requireNonNull(executor);
        this.config = Objects.requireNonNull(config);
        Objects.requireNonNull(timeout);
        this.timeout = timeout.compareTo(config.timeout()) < 0 ? timeout : config.timeout();
        this.headers = Objects.requireNonNull(headers);
    }

    AuthorizedFileRequest obtain(FileSpace space, String path, String operation) {
        var response = post(space, "access", Map.of("path", path, "operation", operation));
        return FileWire.grant(response.body(), config, path, operation);
    }

    ProviderUrl presign(FileLocation location, ProviderUrlMode mode, long ttlSeconds) {
        var response = post(location.space(), "presign", Map.of("path", location.path(),
                "read", mode == ProviderUrlMode.READ, "ttlSeconds", ttlSeconds));
        return FileWire.providerUrl(response.body(), location, mode, ttlSeconds);
    }

    URI stageUrl(FileLocation location) {
        var response = post(location.space(), "stage-url", Map.of("path", location.path()));
        return FileWire.stageUrl(response.body(), response.uri(), location);
    }

    private HttpResponse<byte[]> post(FileSpace space, String action, Map<String, Object> payload) {
        var selected = routing.current();
        var builder = HttpRequest.newBuilder(URI.create(selected.baseUrl() + space.filesPath() + "/" + action))
                .timeout(timeout).header("Accept", "application/json").header("Content-Type", "application/json")
                .header("X-Pangrova-Request-Id", UUID.randomUUID().toString())
                .POST(HttpRequest.BodyPublishers.ofByteArray(
                        FileWire.json(payload)));
        headers.accept(builder);
        var response = executor.executeBounded(routing.bind(selected, builder.build()), FileWire.GRANT_BYTES,
                HttpExchangePurpose.FILE);
        FileWire.requireStatus(response.statusCode(), HttpStatusCodes.OK);
        return response;
    }
}
