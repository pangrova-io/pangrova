package org.pangrova.client.http;

import org.pangrova.common.client.exception.PangrovaProtocolException;

import java.net.URI;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Consumer;

/** Borrows the existing REST request owner, authentication and response mapping without creating a client. */
final class StageImportTransport {
    enum Operation {
        SUBMIT("POST", HttpStatusCodes.ACCEPTED),
        STATUS("GET", HttpStatusCodes.OK),
        SOURCES("GET", HttpStatusCodes.OK),
        CANCEL("DELETE", HttpStatusCodes.ACCEPTED);

        private final String method;
        private final int expectedStatus;

        Operation(String method, int expectedStatus) {
            this.method = method;
            this.expectedStatus = expectedStatus;
        }
    }

    private final EndpointSelector routing;
    private final RetryableHttpExecutor executor;
    private final RestResponseHandler responses;
    private final Duration requestTimeout;
    private final Consumer<HttpRequest.Builder> headers;
    private final BiFunction<Object, String, byte[]> serializer;

    StageImportTransport(EndpointSelector routing, RetryableHttpExecutor executor, RestResponseHandler responses,
            Duration requestTimeout, Consumer<HttpRequest.Builder> headers,
            BiFunction<Object, String, byte[]> serializer) {
        this.routing = Objects.requireNonNull(routing);
        this.executor = Objects.requireNonNull(executor);
        this.responses = Objects.requireNonNull(responses);
        this.requestTimeout = Objects.requireNonNull(requestTimeout);
        this.headers = Objects.requireNonNull(headers);
        this.serializer = Objects.requireNonNull(serializer);
    }

    Duration requestTimeout() {
        return requestTimeout;
    }

    <T> T exchange(Operation operation, String path, Object body, Duration timeout, Class<T> responseType) {
        if ((operation == Operation.SUBMIT) != (body != null)) {
            throw new IllegalArgumentException("Stage import request body differs from operation");
        }
        var selection = routing.current();
        Duration limit = timeout.compareTo(requestTimeout) < 0 ? timeout : requestTimeout;
        var builder = HttpRequest.newBuilder().uri(URI.create(selection.baseUrl() + path))
                .timeout(limit).header("Accept", "application/json");
        if (body == null) {
            builder.method(operation.method, HttpRequest.BodyPublishers.noBody());
        } else {
            builder.method(operation.method, HttpRequest.BodyPublishers.ofByteArray(serializer.apply(body, path)))
                    .header("Content-Type", "application/json")
                    .header("X-Pangrova-Request-Id", UUID.randomUUID().toString());
        }
        headers.accept(builder);
        // Import identity is in the caller's request. Never create a second intent or silently replay a mutation.
        var response = executor.execute(routing.bind(selection, builder.build()));
        responses.check(response);
        if (response.statusCode() != operation.expectedStatus) {
            throw invalidResponse(response.statusCode());
        }
        T result = responses.deserialize(response.body(), responseType, operation.method + " " + path);
        if (result == null) throw invalidResponse(response.statusCode());
        return result;
    }

    private static PangrovaProtocolException invalidResponse(int status) {
        return new PangrovaProtocolException(
                "INVALID_STAGE_IMPORT_RESPONSE", "Stage import response does not match the public contract", status);
    }
}
