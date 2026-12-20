package org.pangrova.client.http;

import org.pangrova.client.http.enums.DatasetHttpOperation;
import java.net.URI;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Consumer;

/** Exact Dataset exchanges on the authenticated existing HTTP owner, without hidden replay or failover. */
final class DatasetTransport {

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
        return exchange(DatasetHttpOperation.VERSION, current(), path, null, timeout);
    }

    byte[] page(Object body) {
        return exchange(DatasetHttpOperation.PAGE, current(), "/v1/training-datasets/next-page", body, timeout);
    }

    byte[] page(Object body, QueryObservation observation) {
        return exchange(DatasetHttpOperation.PAGE, current(), "/v1/training-datasets/next-page", body,
                bounded(observation));
    }

    byte[] physicalMembers(String path, Object body, QueryObservation observation) {
        return exchange(DatasetHttpOperation.PAGE, current(), path, body, bounded(observation));
    }

    byte[] open(EndpointSelector.Selection selected, String path, Object body, QueryObservation observation) {
        return exchange(DatasetHttpOperation.OPEN, selected, path, body, bounded(observation));
    }

    byte[] blobWindow(String path, Object body, QueryObservation observation, int limit) {
        return exchange(DatasetHttpOperation.OPEN, current(), path, body, bounded(observation), limit);
    }

    byte[] submitMerge(String path, Object body, String key, QueryObservation observation) {
        return exchange(DatasetHttpOperation.SUBMIT_MERGE, current(), path, body, bounded(observation),
                DatasetMetadataWire.MAX_RESPONSE_BYTES,
                org.pangrova.common.client.query.SqlSessionIdempotencyKeys.requireValid(key));
    }

    private Duration bounded(QueryObservation observation) {
        long remaining = Math.max(1, observation.deadlineEpochMillis() - System.currentTimeMillis());
        Duration budget = Duration.ofMillis(remaining);
        return timeout.compareTo(budget) < 0 ? timeout : budget;
    }

    void close(EndpointSelector.Selection selected, String readId) {
        byte[] body = exchange(DatasetHttpOperation.CLOSE, selected, "/v1/training-datasets/reads/" + readId, null,
                timeout);
        if (body.length != 0) {
            throw DatasetReadWire.invalid("Dataset close acknowledgement requires an empty HTTP 204 body");
        }
    }

    private byte[] exchange(DatasetHttpOperation operation, EndpointSelector.Selection selected, String path,
            Object body, Duration limit) {
        return exchange(operation, selected, path, body, limit, DatasetMetadataWire.MAX_RESPONSE_BYTES);
    }

    private byte[] exchange(DatasetHttpOperation operation, EndpointSelector.Selection selected, String path,
            Object body, Duration limit, int responseLimit) {
        return exchange(operation, selected, path, body, limit, responseLimit, null);
    }

    private byte[] exchange(DatasetHttpOperation operation, EndpointSelector.Selection selected, String path,
            Object body, Duration limit, int responseLimit, String key) {
        var builder = HttpRequest.newBuilder(URI.create(selected.baseUrl() + path))
                .timeout(limit).header("Accept", "application/json");
        if (body == null) {
            builder.method(operation.method(), HttpRequest.BodyPublishers.noBody());
        } else {
            builder.method(operation.method(), HttpRequest.BodyPublishers.ofByteArray(serializer.apply(body, path)))
                    .header("Content-Type", "application/json");
        }
        if (operation == DatasetHttpOperation.SUBMIT_MERGE) {
            builder.header("Prefer", "respond-async").header("Idempotency-Key", key);
        }
        headers.accept(builder);
        var response = executor.executeBounded(routing.bind(selected, builder.build()),
                responseLimit, operation.purpose());
        responses.checkBounded(response);
        if (response.statusCode() != operation.expected()) {
            throw operation.purpose().invalid("Dataset " + operation.name().toLowerCase(java.util.Locale.ROOT)
                    + " requires HTTP " + operation.expected(), response.statusCode());
        }
        if (operation == DatasetHttpOperation.SUBMIT_MERGE
                && !response.headers().allValues("Preference-Applied").equals(java.util.List.of("respond-async"))) {
            throw DatasetReadWire.invalid("Background merge did not confirm asynchronous admission");
        }
        return response.body();
    }
}
