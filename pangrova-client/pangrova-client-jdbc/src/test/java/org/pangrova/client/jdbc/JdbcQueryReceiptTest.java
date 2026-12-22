package org.pangrova.client.jdbc;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.QueryObservation;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.ResultDisposition;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Recovery must observe the signed owner under this connection's authentication, never submit SQL. */
class JdbcQueryReceiptTest {
    @Test
    void resumeThroughTheConfiguredIngressWithoutResubmitting() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        var calls = new AtomicInteger();
        String id = UUID.randomUUID().toString();
        server.createContext("/", exchange -> {
            try (exchange) {
                calls.incrementAndGet();
                var headers = exchange.getRequestHeaders();
                if (!"GET".equals(exchange.getRequestMethod())
                        || !("/v1/query/" + id + "/state").equals(exchange.getRequestURI().getPath())
                        || !exchange.getRequestURI().getRawQuery().contains("until=DRAINED")
                        || !"Bearer fixture".equals(headers.getFirst("Authorization"))
                        || !"fixture-route".equals(headers.getFirst(QueryOwnerEndpoint.ROUTE_HEADER))) {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                byte[] body = ("""
                        {"query_id":"%s","state":"FINISHED","result_disposition":"NONE","version":1,"drained":true}
                        """).formatted(id).getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.start();
        try (var connection = new PangrovaConnection(PangrovaRestClient.builder()
                .coordinatorHost("127.0.0.1").coordinatorPort(port).httpExecutorThreads(1)
                .bearerToken("fixture").retryPolicy(RetryPolicy.NONE).build(), null)) {
            var signed = receipt(id, port, "fixture-route");
            assertThatThrownBy(() -> connection.resumeQuery(receipt(id, port, null)))
                    .isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> connection.resumeQuery(receipt("1-2-3-4-5", port, "fixture-route")))
                    .isInstanceOf(SQLException.class);
            var result = new QueryObservation(Duration.ofSeconds(5))
                    .await(connection.resumeQuery(signed), QueryWaitTarget.DRAINED);
            assertThat(result.queryId()).isEqualTo(id);
            assertThat(result.state()).isEqualTo("FINISHED");
            assertThat(result.drained()).isTrue();
            connection.close();
            assertThatThrownBy(() -> connection.resumeQuery(signed)).isInstanceOf(SQLException.class);
            assertThat(calls).hasValue(1);
        } finally {
            server.stop(0);
        }
    }

    private static SubmitQueryResponse receipt(String id, int port, String route) {
        return new SubmitQueryResponse(id, "QUEUED", ResultDisposition.PENDING, null, List.of(),
                new QueryOwnerEndpoint("owner", "incarnation", "untrusted.invalid", port, route));
    }
}
