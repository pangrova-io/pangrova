package org.pangrova.client.http;

import java.net.URI;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

/** Borrows the existing Coordinator authentication and owner for one authorized FILE operation. */
final class FileGrantTransport implements FileClient.GrantSource {
    private final EndpointSelector routing;
    private final RetryableHttpExecutor executor;
    private final Duration timeout;
    private final Consumer<HttpRequest.Builder> headers;
    private final FileTransportConfig config;

    FileGrantTransport(EndpointSelector routing, RetryableHttpExecutor executor, Duration timeout,
            Consumer<HttpRequest.Builder> headers, FileTransportConfig config) {
        this.routing = Objects.requireNonNull(routing);
        this.executor = Objects.requireNonNull(executor);
        this.config = Objects.requireNonNull(config);
        Objects.requireNonNull(timeout);
        this.timeout = timeout.compareTo(config.timeout()) < 0 ? timeout : config.timeout();
        this.headers = Objects.requireNonNull(headers);
    }

    @Override
    public AuthorizedFileRequest obtain(FileSpace space, String path, String operation) {
        var selected = routing.current();
        var builder = HttpRequest.newBuilder(URI.create(selected.baseUrl() + space.accessPath()))
                .timeout(timeout).header("Accept", "application/json").header("Content-Type", "application/json")
                .header("X-Pangrova-Request-Id", UUID.randomUUID().toString())
                .POST(HttpRequest.BodyPublishers.ofByteArray(
                        FileWire.json(Map.of("path", path, "operation", operation))));
        headers.accept(builder);
        var response = executor.executeBounded(routing.bind(selected, builder.build()), FileWire.GRANT_BYTES);
        FileWire.requireStatus(response.statusCode(), HttpStatusCodes.OK);
        return FileWire.grant(response.body(), config, path, operation);
    }
}
