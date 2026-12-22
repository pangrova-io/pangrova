package org.pangrova.client.http;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetHistoryProgressClientTest {
    @Test
    void progressUsesAuthenticatedGetAndNeverSubstitutesAnUnavailableBatch(@TempDir Path directory) throws Exception {
        var source = new DatasetClient.HistorySource("orders stream", "lake", "raw", "orders", 3, "run-2");
        var progress = new DatasetClient.HistoryProgress(source, 2, 1, 128, 3, 7, null);
        var bytes = JsonMapperFactory.writer().writeValueAsBytes(progress);
        assertThat(JsonMapperFactory.reader().readTree(bytes).path("mergedIntoVersion").isNull()).isTrue();
        var requests = new CopyOnWriteArrayList<String>();
        var status = new AtomicInteger(200);
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("history-progress", "localhost", false);
            var store = directory.resolve("history.jks");
            TestHttpsEndpoint.writeTrustStore(store, authority.root(), "fixture-password".toCharArray());
            var server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            server.createContext("/v1/training-datasets", exchange -> {
                try (exchange) {
                    requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().toASCIIString() + " "
                            + exchange.getRequestHeaders().getFirst("Authorization") + " "
                            + exchange.getRequestBody().readAllBytes().length);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(status.get(), bytes.length);
                    exchange.getResponseBody().write(bytes);
                }
            });
            server.start();
            try (var rest = PangrovaRestClient.builder().coordinatorHost("localhost")
                    .coordinatorPort(server.getAddress().getPort()).useTls(true).trustStorePath(store.toString())
                    .trustStorePassword("fixture-password").bearerToken("fixture-history").build()) {
                var datasets = rest.trainingDatasets();
                assertThatThrownBy(() -> datasets.retainedHistoryProgress(".."))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThat(datasets.retainedHistoryProgress(source.stream())).isEqualTo(progress);
                status.set(404);
                assertThatThrownBy(() -> datasets.retainedHistoryProgress(source.stream()))
                        .isInstanceOf(PangrovaClientException.class);
            } finally {
                server.stop(0);
            }
        }
        assertThat(requests).hasSize(2).containsOnly(
                "GET /v1/training-datasets/retained-history/sources/orders%20stream/progress Bearer fixture-history 0");
    }
}
