package org.pangrova.client.http;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.query.QueryHistoryStatus;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.net.UriComponents;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.Objects;
import java.util.function.Consumer;

/** Bounded diagnostic observations independent of a live query or its submission receipt. */
public final class QueryDiagnosticsClient {
    private static final int MAX_HISTORY_BYTES = 64 * 1024;
    private static final ObjectReader READER = JsonMapperFactory.reader().forType(JsonNode.class)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

    private final EndpointSelector routing;
    private final RetryableHttpExecutor executor;
    private final RestResponseHandler responses;
    private final Duration timeout;
    private final Consumer<HttpRequest.Builder> headers;

    QueryDiagnosticsClient(EndpointSelector routing, RetryableHttpExecutor executor, RestResponseHandler responses,
            Duration timeout, Consumer<HttpRequest.Builder> headers) {
        this.routing = Objects.requireNonNull(routing);
        this.executor = Objects.requireNonNull(executor);
        this.responses = Objects.requireNonNull(responses);
        this.timeout = Objects.requireNonNull(timeout);
        this.headers = Objects.requireNonNull(headers);
    }

    /** Reads the recorded state for this query on the authorized ingress, without acquiring result authority. */
    public QueryHistoryStatus history(String queryId) {
        String id = QueryHistoryStatus.requireQueryId(queryId);
        String path = "/v1/query/" + UriComponents.encode(id) + "/state?history=true";
        var selected = routing.current();
        var builder = HttpRequest.newBuilder(URI.create(selected.baseUrl() + path))
                .timeout(timeout).GET().header("Accept", "application/json");
        headers.accept(builder);
        var response = executor.executeBounded(routing.bind(selected, builder.build()),
                MAX_HISTORY_BYTES, BoundedHttpExchange.Purpose.QUERY_DIAGNOSTICS);
        responses.checkBounded(response);
        if (response.statusCode() != HttpStatusCodes.OK) {
            throw invalid(response.statusCode());
        }
        return decodeHistory(response.body(), id);
    }

    private static QueryHistoryStatus decodeHistory(byte[] body, String expectedId) {
        try {
            JsonNode node = READER.readTree(body);
            if (node == null || !node.isObject() || node.size() != 2
                    || !node.path("query_id").isTextual() || !node.path("state").isTextual()
                    || !expectedId.equals(node.get("query_id").textValue())) {
                throw invalid(HttpStatusCodes.OK);
            }
            return new QueryHistoryStatus(expectedId, node.get("state").textValue());
        } catch (IOException | IllegalArgumentException failure) {
            throw invalid(HttpStatusCodes.OK);
        }
    }

    private static PangrovaProtocolException invalid(int status) {
        return new PangrovaProtocolException("INVALID_QUERY_DIAGNOSTICS_RESPONSE",
                "Query history does not match the requested diagnostic contract", status);
    }
}
