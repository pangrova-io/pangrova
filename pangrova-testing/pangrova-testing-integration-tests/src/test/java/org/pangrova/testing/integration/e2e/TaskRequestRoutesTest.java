package org.pangrova.testing.integration.e2e;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TaskRequestRoutesTest {
    @Test
    void interceptsOnlyTasksOnOneWorkerAndRetainsTheOriginalDestination() throws Exception {
        var routes = new TaskRequestRoutes();
        var relay = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 4);
        var worker = URI.create("http://127.0.0.1:12345");
        var task = worker.resolve("/v1/task/attempt-7");
        var observed = new AtomicReference<URI>();
        relay.createContext("/v1/task", exchange -> {
            try (exchange) {
                observed.set(exchange.getRequestURI());
                exchange.sendResponseHeaders(204, -1);
            }
        });
        relay.start();
        try {
            int port = relay.getAddress().getPort();
            var client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).proxy(routes).build();
            try (var original = routes.intercept(worker, port)) {
                assertThatThrownBy(() -> routes.intercept(worker, port)).isInstanceOf(IllegalStateException.class);
                assertThat(routes.select(worker.resolve("/v1/tasks"))).containsExactly(Proxy.NO_PROXY);
                assertThat(routes.select(URI.create("http://127.0.0.1:12346/v1/task"))).containsExactly(Proxy.NO_PROXY);
                assertThat(routes.select(URI.create("https://127.0.0.1:12345/v1/task"))).containsExactly(Proxy.NO_PROXY);
                var request = HttpRequest.newBuilder(task).timeout(Duration.ofSeconds(5)).DELETE().build();
                assertThat(client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(204);
                assertThat(observed.get()).isEqualTo(task);
            }
            assertThat(routes.select(task)).containsExactly(Proxy.NO_PROXY);
        } finally {
            relay.stop(0);
        }
    }
}
