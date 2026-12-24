package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.container.Suspended;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.StreamingOutput;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.junit.jupiter.api.Test;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;

import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetMediaResponseBudgetTest {
    @Test
    void concurrentTenantsAndBothTerminalSignalsControlTheExactReservation() {
        var budget = new DatasetMediaResponseBudget(4096, 2048);
        var first = budget.reserve("tenant-a", 1024, 1);
        var second = budget.reserve("tenant-b", 1024, 1);
        assertExhausted(budget, "tenant-c");
        first.transportDone();
        first.transportDone();
        assertExhausted(budget, "tenant-a");
        first.readDone();
        first.readDone();
        var retry = budget.reserve("tenant-a", 1024, 1);
        second.readDone();
        assertExhausted(budget, "tenant-b");
        second.transportDone();
        var after = budget.reserve("tenant-b", 1024, 1);
        retry.readDone();
        retry.transportDone();
        after.transportDone();
        after.readDone();
        var last = budget.reserve("tenant-c", 1024, 1);
        last.transportDone();
        last.readDone();
    }

    @Test
    void holdsWhileTheRealHttpBodyIsSlowAndReleasesAfterDelivery() throws Exception {
        var probe = new SlowTransferResource();
        var server = start(probe);
        try {
            var base = URI.create("http://127.0.0.1:" + EmbeddedHttpServerFactory.getPort(server) + "/budget/");
            var client = HttpClient.newHttpClient();
            var held = client.sendAsync(fetch(base, "tenant-a/hold"), HttpResponse.BodyHandlers.ofByteArray());
            assertThat(probe.bodyStarted.await(10, TimeUnit.SECONDS)).isTrue();
            var exhausted = client.send(fetch(base, "tenant-a/read"), HttpResponse.BodyHandlers.ofByteArray());
            assertThat(exhausted.statusCode()).isEqualTo(429);
            assertThat(exhausted.headers().firstValue("Retry-After")).contains("1");
            assertThat(client.send(fetch(base, "tenant-b/read"), HttpResponse.BodyHandlers.ofByteArray())
                    .statusCode()).isEqualTo(200);
            assertThat(held).isNotDone();
            probe.finishBody.countDown();
            assertThat(held.get(10, TimeUnit.SECONDS).body()).hasSize(1024);
            awaitAvailable(base, client);
        } finally {
            probe.finishBody.countDown();
            server.stop();
        }
    }

    @Test
    void abortedRealHttpConnectionDoesNotStrandTheReservation() throws Exception {
        var probe = new SlowTransferResource();
        var server = start(probe);
        try {
            int port = EmbeddedHttpServerFactory.getPort(server);
            try (var connection = new Socket("127.0.0.1", port)) {
                connection.setSoLinger(true, 0);
                var request = "GET /budget/tenant-a/hold HTTP/1.1\r\nHost: localhost\r\n\r\n";
                connection.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
                connection.getOutputStream().flush();
                assertThat(probe.bodyStarted.await(10, TimeUnit.SECONDS)).isTrue();
            }
            probe.finishBody.countDown();
            awaitAvailable(URI.create("http://127.0.0.1:" + port + "/budget/"), HttpClient.newHttpClient());
        } finally {
            probe.finishBody.countDown();
            server.stop();
        }
    }

    private static org.eclipse.jetty.server.Server start(SlowTransferResource probe) throws Exception {
        var handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
        handler.setContextPath("/");
        handler.addServlet(new ServletHolder(new ServletContainer(new ResourceConfig().register(probe))), "/*");
        var server = EmbeddedHttpServerFactory.create(0, handler);
        server.start();
        return server;
    }

    private static void awaitAvailable(URI base, HttpClient client) {
        org.awaitility.Awaitility.await().pollInterval(Duration.ofMillis(50)).atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    var probe = client.send(fetch(base, "tenant-a/read"), HttpResponse.BodyHandlers.ofByteArray());
                    assertThat(probe.statusCode()).isEqualTo(200);
                    assertThat(probe.body()).hasSize(1024);
                });
    }

    private static void assertExhausted(DatasetMediaResponseBudget budget, String tenant) {
        assertThatThrownBy(() -> budget.reserve(tenant, 1024, 1)).isInstanceOfSatisfying(WebApplicationException.class,
                failure -> assertThat(failure.getResponse().getStatus()).isEqualTo(429));
    }

    private static HttpRequest fetch(URI base, String relative) {
        return HttpRequest.newBuilder(base.resolve(relative)).timeout(Duration.ofSeconds(15)).GET().build();
    }

    /** Drives the real JAX-RS completion callbacks while holding the actual HTTP body open. */
    @Path("/budget")
    public static final class SlowTransferResource {
        private final DatasetMediaResponseBudget budget = new DatasetMediaResponseBudget(4096, 2048);
        private final CountDownLatch bodyStarted = new CountDownLatch(1);
        private final CountDownLatch finishBody = new CountDownLatch(1);

        /** Starts a real streamed response through the same budget and completion path. */
        @GET
        @Path("/{tenant}/{mode}")
        public void get(@PathParam("tenant") String tenant, @PathParam("mode") String mode,
                @Suspended AsyncResponse response) {
            budget.submit(tenant, 1024, 1, response, stopped -> CompletableFuture.completedFuture(new byte[1024]),
                    bytes -> Response.ok((StreamingOutput) stream -> {
                        if ("hold".equals(mode)) {
                            bodyStarted.countDown();
                            try {
                                if (!finishBody.await(10, TimeUnit.SECONDS)) throw new IOException("Fixture timeout");
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                throw new IOException(interrupted);
                            }
                        }
                        stream.write(bytes);
                    }).build());
        }
    }
}
