package org.pangrova.client.http;

import org.pangrova.client.http.constants.HttpStatusCodes;
import org.pangrova.client.http.enums.HttpExchangePurpose;
import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.common.client.enums.QueryLifecycleState;
import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.ResultDisposition;

import java.net.URI;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

/** Shared live query status request and coherence contract, with an exact Dataset admission origin. */
final class LiveQueryStatusTransport {
    record Identity(String queryId, String observer, Long version) {}

    record Request(HttpRequest request, long remaining, String path) {}

    private final EndpointSelector routing;
    private final RetryableHttpExecutor executor;
    private final RestResponseHandler responses;
    private final Duration requestTimeout;
    private final Consumer<HttpRequest.Builder> headers;

    LiveQueryStatusTransport(EndpointSelector routing, RetryableHttpExecutor executor, RestResponseHandler responses,
            Duration requestTimeout, Consumer<HttpRequest.Builder> headers) {
        this.routing = Objects.requireNonNull(routing);
        this.executor = Objects.requireNonNull(executor);
        this.responses = Objects.requireNonNull(responses);
        this.requestTimeout = Objects.requireNonNull(requestTimeout);
        this.headers = Objects.requireNonNull(headers);
    }

    /** Only signed ordinary queries can change owner; the caller supplies its actual route. */
    Request request(EndpointSelector.Selection origin, String ticket, Identity identity,
            QueryWaitTarget target, long deadlineEpochMillis, boolean wait) {
        long now = System.currentTimeMillis();
        if (deadlineEpochMillis <= now) throw statusDeadline(identity.queryId(), null);
        long remaining = deadlineEpochMillis == Long.MAX_VALUE ? Long.MAX_VALUE : deadlineEpochMillis - now;
        long requestMillis = Math.min(requestTimeout.toMillis(), remaining);
        boolean followVersion = target == QueryWaitTarget.NEXT_VERSION;
        long waitMillis = !wait || (followVersion && identity.version() == null) ? 0
                : Math.min(QueryStatusResponse.MAX_WAIT_MILLIS, requestMillis / 2);
        String path = "/v1/query/" + identity.queryId() + "/state?afterVersion="
                + (identity.version() == null ? 0 : identity.version()) + "&waitMs=" + waitMillis;
        if (!followVersion) path += "&until=" + target.name();
        var builder = HttpRequest.newBuilder(URI.create(origin.baseUrl() + path))
                .timeout(Duration.ofMillis(Math.max(1, requestMillis))).GET()
                .header("Accept", "application/json")
                .header("X-Pangrova-Query-Observer", identity.observer());
        headers.accept(builder);
        addRouteTicket(builder, ticket);
        return new Request(builder.build(), remaining, path);
    }

    static void addRouteTicket(HttpRequest.Builder builder, String routeTicket) {
        if (routeTicket != null) {
            builder.header(QueryOwnerEndpoint.ROUTE_HEADER, routeTicket);
        }
    }

    static boolean coherent(QueryStatusResponse status, String queryId, Long version) {
        return status != null && queryId.equals(status.queryId())
                && status.version() != null
                && status.version() >= 0
                && status.drained() != null
                && (version == null || status.version() >= version);
    }

    static PangrovaConnectionException statusDeadline(String queryId, Throwable cause) {
        return new PangrovaConnectionException(ClientFailureCode.QUERY_STATUS_DEADLINE_EXCEEDED.code(),
                "Query deadline exceeded waiting for state queryId=" + queryId, cause);
    }

    QueryObservation.StatusReader datasetReader(String readId, EndpointSelector.Selection origin,
            ResultEndpoint endpoint) {
        return new DatasetStatusReader(readId, origin, endpoint);
    }

    /** No synthetic SQL submission, route ticket, fallback owner or recovery for Dataset receipts. */
    private final class DatasetStatusReader implements QueryObservation.StatusReader {
        private final String readId;
        private final EndpointSelector.Selection origin;
        private final ResultEndpoint endpoint;
        private final String observer = UUID.randomUUID().toString();
        private Long version;

        DatasetStatusReader(String readId, EndpointSelector.Selection origin, ResultEndpoint endpoint) {
            this.readId = readId;
            this.origin = origin;
            this.endpoint = Objects.requireNonNull(endpoint);
        }

        @Override
        public QueryStatusResponse awaitStatus(QueryWaitTarget target, long deadlineEpochMillis) {
            var request = request(origin, null, new Identity(readId, observer, version),
                    target, deadlineEpochMillis, true);
            var response = executor.executeBounded(routing.bind(origin, request.request()),
                    DatasetMetadataWire.MAX_RESPONSE_BYTES, HttpExchangePurpose.DATASET_READ);
            responses.checkBounded(response);
            if (response.statusCode() != HttpStatusCodes.OK) {
                throw DatasetReadWire.invalid("Dataset read live status requires HTTP 200");
            }
            var status = DatasetReadWire.status(response.body());
            if (!coherent(status, readId, version) || status.branchSelection() != null) {
                throw DatasetReadWire.invalid("Dataset read status differs from its exact live identity");
            }
            // The terminal live owner must confirm the same stream that actually reached EOF.
            if (status.lifecycleState() == QueryLifecycleState.FINISHED
                    && (status.resultDisposition() != ResultDisposition.STREAM
                            || !endpoint.equals(status.resultEndpoint()))) {
                throw DatasetReadWire.invalid("Dataset read completion differs from its admitted Flight result");
            }
            version = status.version();
            return status;
        }
    }
}
