package org.pangrova.client.http;

import org.pangrova.common.client.enums.ClientFailureCode;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;
import org.pangrova.client.http.constants.HttpStatusCodes;
import org.pangrova.client.http.enums.HttpExchangePurpose;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.net.UriComponents;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Reads query lineage facts from the Coordinator's durable outbox.
 *
 * <p>Supports lookup by query identity, by source dataset, and by target dataset.</p>
 */
public final class LineageClient {
    private static final int MAX_LINEAGE_BYTES = 4 * 1024 * 1024;
    private static final String JSON = "application/json";
    private static final ObjectReader READER = JsonMapperFactory.reader().forType(JsonNode.class)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

    private final EndpointSelector routing;
    private final RetryableHttpExecutor executor;
    private final RestResponseHandler responses;
    private final Duration timeout;
    private final Consumer<HttpRequest.Builder> headers;

    LineageClient(EndpointSelector routing, RetryableHttpExecutor executor, RestResponseHandler responses,
            Duration timeout, Consumer<HttpRequest.Builder> headers) {
        this.routing = Objects.requireNonNull(routing);
        this.executor = Objects.requireNonNull(executor);
        this.responses = Objects.requireNonNull(responses);
        this.timeout = Objects.requireNonNull(timeout);
        this.headers = Objects.requireNonNull(headers);
    }

    /** Looks up the lineage fact for an exact query identity. */
    public JsonNode findByQueryId(String queryId) {
        Objects.requireNonNull(queryId, "queryId");
        if (queryId.isBlank()) {
            throw new IllegalArgumentException("queryId must not be blank");
        }
        String path = "/v1/lineage/query?query_id=" + UriComponents.encode(queryId);
        return read(path, "Lineage by query");
    }

    /** Lists lineage facts that read from the named dataset. */
    public JsonNode findBySourceDataset(String dataset, int limit) {
        Objects.requireNonNull(dataset, "dataset");
        if (dataset.isBlank()) {
            throw new IllegalArgumentException("dataset must not be blank");
        }
        String path = "/v1/lineage/source?dataset=" + UriComponents.encode(dataset)
                + "&limit=" + Math.max(1, limit);
        return read(path, "Lineage by source");
    }

    /** Lists lineage facts that wrote to the named dataset. */
    public JsonNode findByTargetDataset(String dataset, int limit) {
        Objects.requireNonNull(dataset, "dataset");
        if (dataset.isBlank()) {
            throw new IllegalArgumentException("dataset must not be blank");
        }
        String path = "/v1/lineage/target?dataset=" + UriComponents.encode(dataset)
                + "&limit=" + Math.max(1, limit);
        return read(path, "Lineage by target");
    }

    private JsonNode read(String path, String operation) {
        var selected = routing.current();
        var builder = HttpRequest.newBuilder(URI.create(selected.baseUrl() + path))
                .timeout(timeout).GET().header("Accept", JSON);
        headers.accept(builder);
        var response = executor.executeBounded(routing.bind(selected, builder.build()),
                MAX_LINEAGE_BYTES, HttpExchangePurpose.QUERY_DIAGNOSTICS);
        responses.checkBounded(response);
        if (response.statusCode() != HttpStatusCodes.OK) {
            throw invalid(response.statusCode(), operation);
        }
        try {
            return READER.readTree(response.body());
        } catch (IOException failure) {
            throw new PangrovaProtocolException(ClientFailureCode.INVALID_LINEAGE_RESPONSE.code(),
                    operation + " returned invalid JSON", response.statusCode());
        }
    }

    private static PangrovaProtocolException invalid(int status, String operation) {
        return new PangrovaProtocolException(ClientFailureCode.INVALID_LINEAGE_RESPONSE.code(),
                operation + " failed with HTTP " + status, status);
    }
}
