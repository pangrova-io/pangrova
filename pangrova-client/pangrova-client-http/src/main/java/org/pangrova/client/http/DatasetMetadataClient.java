package org.pangrova.client.http;

import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.metadata.DatasetVersionId;
import org.pangrova.common.client.metadata.DatasetVersionStatus;
import org.pangrova.common.net.UriComponents;

import java.net.URI;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.Objects;
import java.util.function.Consumer;

/** Inspects exact Dataset lifecycle metadata through the existing REST client owner. */
public final class DatasetMetadataClient {
    private final EndpointSelector routing;
    private final RetryableHttpExecutor executor;
    private final RestResponseHandler responses;
    private final Duration timeout;
    private final Consumer<HttpRequest.Builder> headers;

    DatasetMetadataClient(EndpointSelector routing, RetryableHttpExecutor executor, RestResponseHandler responses,
            Duration timeout, Consumer<HttpRequest.Builder> headers) {
        this.routing = Objects.requireNonNull(routing);
        this.executor = Objects.requireNonNull(executor);
        this.responses = Objects.requireNonNull(responses);
        this.timeout = Objects.requireNonNull(timeout);
        this.headers = Objects.requireNonNull(headers);
    }

    /** Returns one selected logical version, not a read lease or physical data grant. */
    public DatasetVersionStatus versionStatus(DatasetVersionId id) {
        Objects.requireNonNull(id, "Dataset version ID");
        String path = "/v1/training-datasets/" + UriComponents.encode(id.catalog()) + "/"
                + UriComponents.encode(id.schema()) + "/" + UriComponents.encode(id.name())
                + "/versions/" + id.version();
        var selected = routing.current();
        var builder = HttpRequest.newBuilder(URI.create(selected.baseUrl() + path))
                .timeout(timeout).GET().header("Accept", "application/json");
        headers.accept(builder);
        // Read-only observation, one bounded exchange; no implicit admission or replay.
        var response = executor.executeBounded(routing.bind(selected, builder.build()),
                DatasetMetadataWire.MAX_RESPONSE_BYTES, BoundedHttpExchange.Purpose.DATASET_METADATA);
        responses.checkBounded(response);
        if (response.statusCode() != HttpStatusCodes.OK) {
            throw new PangrovaProtocolException("INVALID_DATASET_METADATA_RESPONSE",
                    "Dataset version observation requires HTTP 200", response.statusCode());
        }
        return DatasetMetadataWire.version(response.body(), id);
    }
}
