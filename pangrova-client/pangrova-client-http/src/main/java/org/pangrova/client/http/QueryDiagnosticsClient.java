package org.pangrova.client.http;

import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.client.http.constants.HttpStatusCodes;
import org.pangrova.client.http.enums.QueryProfileSource;
import org.pangrova.client.http.enums.HttpExchangePurpose;
import com.fasterxml.jackson.core.StreamReadConstraints;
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
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.regex.Pattern;

/** Bounded diagnostic observations independent of a live query or its submission receipt. */
public final class QueryDiagnosticsClient {
    private static final int MAX_HISTORY_BYTES = 64 * 1024;
    private static final int MAX_PROFILE_BYTES = 16 * 1024 * 1024;
    private static final int MAX_PROFILE_DEPTH = 64;
    private static final String JSON = "application/json";
    private static final String SVG = "image/svg+xml";
    private static final Pattern SVG_MEDIA_TYPE = Pattern.compile(Pattern.quote(SVG), Pattern.CASE_INSENSITIVE);
    private static final ObjectReader READER = JsonMapperFactory.reader().forType(JsonNode.class)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);
    private static final ObjectReader PROFILE_READER = profileReader();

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
        return decodeHistory(read(path, MAX_HISTORY_BYTES, "Query history", JSON).body(), id);
    }

    /** Reads the selected query's retained profile from the explicitly requested diagnostic source. */
    public QueryProfileSnapshot profile(String queryId, QueryProfileSource source) {
        String id = QueryHistoryStatus.requireQueryId(queryId);
        Objects.requireNonNull(source, "Profile source");
        String path = "/v1/query/profile/" + UriComponents.encode(id) + "/json";
        if (source == QueryProfileSource.DURABLE_HISTORY) path += "?history=true";
        byte[] body = read(path, MAX_PROFILE_BYTES, "Query profile", JSON).body();
        try {
            return new QueryProfileSnapshot(PROFILE_READER.readTree(body), id, source);
        } catch (IOException | IllegalArgumentException invalidProfile) {
            throw invalid(HttpStatusCodes.OK, "Query profile");
        }
    }

    /**
     * Reads the authorized current flame graph as bounded raw SVG bytes, without rendering or parsing them.
     * The diagnostic does not establish ownership of a live result or access to durable profile history.
     */
    public byte[] flameGraph(String queryId) {
        String id = QueryHistoryStatus.requireQueryId(queryId);
        String path = "/v1/query/profile/" + UriComponents.encode(id);
        var response = read(path, MAX_PROFILE_BYTES, "Query flame graph", SVG);
        var mediaTypes = response.headers().allValues("Content-Type");
        if (mediaTypes.size() != 1 || !SVG_MEDIA_TYPE.matcher(mediaTypes.get(0).split(";", 2)[0].trim()).matches()
                || response.body().length == 0) {
            throw invalid(HttpStatusCodes.OK, "Query flame graph");
        }
        return response.body();
    }

    private HttpResponse<byte[]> read(String path, int maxBytes, String operation, String accept) {
        var selected = routing.current();
        var builder = HttpRequest.newBuilder(URI.create(selected.baseUrl() + path))
                .timeout(timeout).GET().header("Accept", accept);
        headers.accept(builder);
        var response = executor.executeBounded(routing.bind(selected, builder.build()),
                maxBytes, HttpExchangePurpose.QUERY_DIAGNOSTICS);
        responses.checkBounded(response);
        if (response.statusCode() != HttpStatusCodes.OK) {
            throw invalid(response.statusCode(), operation);
        }
        return response;
    }

    private static ObjectReader profileReader() {
        var mapper = JsonMapperFactory.create();
        mapper.getFactory().setStreamReadConstraints(StreamReadConstraints.builder()
                .maxNestingDepth(MAX_PROFILE_DEPTH).build());
        return mapper.readerFor(JsonNode.class).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);
    }

    private static QueryHistoryStatus decodeHistory(byte[] body, String expectedId) {
        try {
            JsonNode node = READER.readTree(body);
            if (node == null || !node.isObject() || node.size() != 2
                    || !node.path("query_id").isTextual() || !node.path("state").isTextual()
                    || !expectedId.equals(node.get("query_id").textValue())) {
                throw invalid(HttpStatusCodes.OK, "Query history");
            }
            return new QueryHistoryStatus(expectedId, node.get("state").textValue());
        } catch (IOException | IllegalArgumentException failure) {
            throw invalid(HttpStatusCodes.OK, "Query history");
        }
    }

    private static PangrovaProtocolException invalid(int status, String operation) {
        return new PangrovaProtocolException(ClientFailureCode.INVALID_QUERY_DIAGNOSTICS_RESPONSE.code(),
                operation + " does not match the requested diagnostic contract", status);
    }
}
