package org.pangrova.client.http;

import java.net.URI;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Consumer;

/** Exact Dataset exchanges on the authenticated existing HTTP owner, without hidden replay or failover. */
final class DatasetTransport {
    private enum Operation {
        VERSION("GET", BoundedHttpExchange.Purpose.DATASET_METADATA, HttpStatusCodes.OK),
        PAGE("POST", BoundedHttpExchange.Purpose.DATASET_METADATA, HttpStatusCodes.OK),
        OPEN("POST", BoundedHttpExchange.Purpose.DATASET_READ, HttpStatusCodes.OK),
        CLOSE("DELETE", BoundedHttpExchange.Purpose.DATASET_READ, HttpStatusCodes.NO_CONTENT);

        private final String method;
        private final BoundedHttpExchange.Purpose purpose;
        private final int expected;

        Operation(String method, BoundedHttpExchange.Purpose purpose, int expected) {
            this.method = method;
            this.purpose = purpose;
            this.expected = expected;
        }
    }

    private final EndpointSelector routing;
    private final RetryableHttpExecutor executor;
    private final RestResponseHandler responses;
    private final Duration timeout;
    private final Consumer<HttpRequest.Builder> headers;
    private final BiFunction<Object, String, byte[]> serializer;

    DatasetTransport(EndpointSelector routing, RetryableHttpExecutor executor, RestResponseHandler responses,
            Duration timeout, Consumer<HttpRequest.Builder> headers, BiFunction<Object, String, byte[]> serializer) {
        this.routing = Objects.requireNonNull(routing);
        this.executor = Objects.requireNonNull(executor);
        this.responses = Objects.requireNonNull(responses);
        this.timeout = Objects.requireNonNull(timeout);
        this.headers = Objects.requireNonNull(headers);
        this.serializer = Objects.requireNonNull(serializer);
    }

    EndpointSelector.Selection current() {
        return routing.current();
    }

    byte[] version(String path) {
        return exchange(Operation.VERSION, current(), path, null, timeout);
    }

    byte[] page(Object body) {
        return exchange(Operation.PAGE, current(), "/v1/training-datasets/next-page", body, timeout);
    }

    byte[] open(EndpointSelector.Selection selected, String path, Object body, QueryObservation observation) {
        long remaining = Math.max(1, observation.deadlineEpochMillis() - System.currentTimeMillis());
        Duration budget = Duration.ofMillis(remaining);
        return exchange(Operation.OPEN, selected, path, body, timeout.compareTo(budget) < 0 ? timeout : budget);
    }

    void close(EndpointSelector.Selection selected, String readId) {
        byte[] body = exchange(Operation.CLOSE, selected, "/v1/training-datasets/reads/" + readId, null, timeout);
        if (body.length != 0) {
            throw DatasetReadWire.invalid("Dataset close acknowledgement requires an empty HTTP 204 body");
        }
    }

    private byte[] exchange(Operation operation, EndpointSelector.Selection selected, String path,
            Object body, Duration limit) {
        var builder = HttpRequest.newBuilder(URI.create(selected.baseUrl() + path))
                .timeout(limit).header("Accept", "application/json");
        if (body == null) {
            builder.method(operation.method, HttpRequest.BodyPublishers.noBody());
        } else {
            builder.method(operation.method, HttpRequest.BodyPublishers.ofByteArray(serializer.apply(body, path)))
                    .header("Content-Type", "application/json");
        }
        headers.accept(builder);
        var response = executor.executeBounded(routing.bind(selected, builder.build()),
                DatasetMetadataWire.MAX_RESPONSE_BYTES, operation.purpose);
        responses.checkBounded(response);
        if (response.statusCode() != operation.expected) {
            throw operation.purpose.invalid("Dataset " + operation.name().toLowerCase(java.util.Locale.ROOT)
                    + " requires HTTP " + operation.expected, response.statusCode());
        }
        return response.body();
    }
}
