package org.pangrova.client.http;

import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.metadata.DatasetPage;
import org.pangrova.common.client.metadata.DatasetRangeRequest;
import org.pangrova.common.client.metadata.DatasetVersionId;
import org.pangrova.common.client.metadata.DatasetVersionStatus;
import org.pangrova.common.net.UriComponents;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Consumer;

/** Inspects exact Dataset lifecycle metadata through the existing REST client owner. */
public final class DatasetMetadataClient {
    private static final String NEXT_PAGE_PATH = "/v1/training-datasets/next-page";

    private final EndpointSelector routing;
    private final RetryableHttpExecutor executor;
    private final RestResponseHandler responses;
    private final Duration timeout;
    private final Consumer<HttpRequest.Builder> headers;
    private final BiFunction<Object, String, byte[]> serializer;

    DatasetMetadataClient(EndpointSelector routing, RetryableHttpExecutor executor, RestResponseHandler responses,
            Duration timeout, Consumer<HttpRequest.Builder> headers,
            BiFunction<Object, String, byte[]> serializer) {
        this.routing = Objects.requireNonNull(routing);
        this.executor = Objects.requireNonNull(executor);
        this.responses = Objects.requireNonNull(responses);
        this.timeout = Objects.requireNonNull(timeout);
        this.headers = Objects.requireNonNull(headers);
        this.serializer = Objects.requireNonNull(serializer);
    }

    /** Returns one selected logical version, not a read lease or physical data grant. */
    public DatasetVersionStatus versionStatus(DatasetVersionId id) {
        Objects.requireNonNull(id, "Dataset version ID");
        String path = "/v1/training-datasets/" + UriComponents.encode(id.catalog()) + "/"
                + UriComponents.encode(id.schema()) + "/" + UriComponents.encode(id.name())
                + "/versions/" + id.version();
        return DatasetMetadataWire.version(exchange(path, HttpRequest.Builder::GET).body(), id);
    }

    /** Discovers one contiguous immutable prefix without acquiring a read lease or object location. */
    public DatasetPage nextPage(DatasetRangeRequest request) {
        Objects.requireNonNull(request, "Dataset range request");
        requireRetained(request);
        var payload = serializer.apply(DatasetMetadataWire.payload(request), NEXT_PAGE_PATH);
        var response = exchange(NEXT_PAGE_PATH, builder -> builder
                .POST(HttpRequest.BodyPublishers.ofByteArray(payload))
                .header("Content-Type", "application/json"));
        var page = DatasetMetadataWire.page(response.body(), request);
        requireRetained(request);
        return page;
    }

    private HttpResponse<byte[]> exchange(String path, Consumer<HttpRequest.Builder> configure) {
        var selected = routing.current();
        var builder = HttpRequest.newBuilder(URI.create(selected.baseUrl() + path))
                .timeout(timeout).header("Accept", "application/json");
        configure.accept(builder);
        headers.accept(builder);
        // Read-only observation, one bounded exchange; no implicit admission or replay.
        var response = executor.executeBounded(routing.bind(selected, builder.build()),
                DatasetMetadataWire.MAX_RESPONSE_BYTES, BoundedHttpExchange.Purpose.DATASET_METADATA);
        responses.checkBounded(response);
        if (response.statusCode() != HttpStatusCodes.OK) {
            throw new PangrovaProtocolException("INVALID_DATASET_METADATA_RESPONSE",
                    "Dataset metadata observation requires HTTP 200", response.statusCode());
        }
        return response;
    }

    private static void requireRetained(DatasetRangeRequest request) {
        if (!Instant.now().isBefore(request.versionStatus().retentionUntil())) {
            throw new PangrovaClientException("DATASET_RETENTION_EXPIRED",
                    "Dataset version retention has expired");
        }
    }
}
