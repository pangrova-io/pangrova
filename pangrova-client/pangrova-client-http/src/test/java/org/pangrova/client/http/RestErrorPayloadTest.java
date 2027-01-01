package org.pangrova.client.http;

import com.sun.net.httpserver.HttpServer;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.exception.PangrovaServerException;
import org.pangrova.common.client.session.RetryPolicy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RestErrorPayloadTest {
    @ParameterizedTest
    @ValueSource(strings = {"not json", "null", "{}", "{\"error_code\":\"\",\"message\":\"invalid\"}"})
    void malformedServerErrorRetainsHttpClassificationAndCause(String body) throws Exception {
        assertMalformedError(body, 503, PangrovaServerException.class, "SERVER_ERROR_UNPARSEABLE");
    }

    @ParameterizedTest
    @ValueSource(strings = {"not json", "null", "{}", "{\"error_code\":\"INVALID\"}"})
    void malformedClientErrorRetainsHttpClassificationAndCause(String body) throws Exception {
        assertMalformedError(body, 400, PangrovaProtocolException.class, "UNEXPECTED_HTTP_STATUS");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"error\":{\"message\":\"Table does not exist\",\"type\":\"NoSuchTableException\",\"code\":404}}",
            "{\"error\":{\"message\":\"Token expired\",\"type\":\"NotAuthorizedException\",\"code\":401}}"})
    void catalogErrorBodyIsClassifiedByItsIcebergType(String body) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/namespaces", exchange -> {
            try (exchange) {
                byte[] payload = body.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(404, payload.length);
                exchange.getResponseBody().write(payload);
            }
        });
        server.start();
        try (var client = PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(server.getAddress().getPort()).retryPolicy(RetryPolicy.NONE).build()) {
            assertThatThrownBy(client::listCatalogs)
                    .isExactlyInstanceOf(PangrovaClientException.class)
                    .satisfies(error -> {
                        var typed = (PangrovaClientException) error;
                        assertThat(typed.errorCode()).isIn("NoSuchTableException", "NotAuthorizedException");
                        assertThat(typed.getMessage()).isNotBlank();
                    });
        } finally {
            server.stop(0);
        }
    }

    @Test
    void catalogErrorBodyWithoutTypeOrMessageStaysMalformed() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/namespaces", exchange -> {
            try (exchange) {
                byte[] payload = "{\"error\":{\"code\":404}}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(404, payload.length);
                exchange.getResponseBody().write(payload);
            }
        });
        server.start();
        try (var client = PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(server.getAddress().getPort()).retryPolicy(RetryPolicy.NONE).build()) {
            assertThatThrownBy(client::listCatalogs)
                    .isInstanceOf(PangrovaProtocolException.class)
                    .satisfies(error -> assertThat(((PangrovaClientException) error).errorCode())
                            .isEqualTo("UNEXPECTED_HTTP_STATUS"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void catalogListingDoesNotFlattenNestedNamespaces() throws Exception {
        var response = new AtomicReference<>("{\"namespaces\":[[\"lake\"],[\"read-only\"]]}");
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/namespaces", exchange -> {
            try (exchange) {
                byte[] payload = response.get().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, payload.length);
                exchange.getResponseBody().write(payload);
            }
        });
        server.start();
        try (var client = PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(server.getAddress().getPort()).retryPolicy(RetryPolicy.NONE).build()) {
            assertThat(client.listCatalogs()).containsExactly("lake", "read-only");
            response.set("{\"namespaces\":[[\"lake\"],[\"other\",\"bronze\"]]}");
            assertThatThrownBy(client::listCatalogs)
                    .isInstanceOfSatisfying(PangrovaProtocolException.class, error -> {
                        assertThat(error.errorCode()).isEqualTo("INVALID_CATALOG_METADATA_RESPONSE");
                        assertThat(error.httpStatusCode()).isEqualTo(200);
                    });
            response.set("{\"namespaces\":[]}");
            assertThat(client.listCatalogs()).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    private void assertMalformedError(String body, int status,
                                      Class<? extends PangrovaClientException> expectedType,
                                      String expectedCode) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/query/submit", exchange -> {
            try (exchange) {
                byte[] payload = body.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(status, payload.length);
                exchange.getResponseBody().write(payload);
            }
        });
        server.start();
        try (var client = PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(server.getAddress().getPort()).retryPolicy(RetryPolicy.NONE).build()) {
            assertThatThrownBy(() -> client.submitQuery("SELECT 1", Map.of()))
                    .isInstanceOf(expectedType).hasCauseInstanceOf(Exception.class)
                    .satisfies(error -> {
                        var typed = (PangrovaClientException) error;
                        assertThat(typed.errorCode()).isEqualTo(expectedCode);
                        if (typed instanceof PangrovaServerException serverError) {
                            assertThat(serverError.httpStatusCode()).isEqualTo(status);
                        } else {
                            assertThat(((PangrovaProtocolException) typed).httpStatusCode()).isEqualTo(status);
                        }
                    });
        } finally {
            server.stop(0);
        }
    }
}
