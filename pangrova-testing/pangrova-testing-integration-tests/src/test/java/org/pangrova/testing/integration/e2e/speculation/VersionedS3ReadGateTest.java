package org.pangrova.testing.integration.e2e.speculation;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class VersionedS3ReadGateTest {
    @Test
    void holdsOnlyTheRealSelectedVersionedRangeResponseWithoutRewritingItsBytes() throws Exception {
        var backend = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var requests = new ConcurrentLinkedQueue<String>();
        backend.createContext("/bucket/media", exchange -> {
            try (exchange) {
                String version = exchange.getRequestURI().getQuery().substring("versionId=".length());
                requests.add(version + "|" + exchange.getRequestHeaders().getFirst("Range"));
                exchange.getResponseHeaders().set("x-amz-version-id", version);
                exchange.getResponseHeaders().set("Content-Range", "bytes 0-0/10");
                exchange.sendResponseHeaders(206, 1);
                exchange.getResponseBody().write(version.equals("original") ? 'A' : 'B');
            }
        });
        backend.start();
        try (var gate = new VersionedS3ReadGate(URI.create("http://127.0.0.1:" + backend.getAddress().getPort()))) {
            var client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            java.util.concurrent.CompletableFuture<HttpResponse<String>> original;
            try (var held = gate.hold("/bucket/media", "original")) {
                var unrelated = client.send(request(gate, "replacement"), HttpResponse.BodyHandlers.ofString());
                assertThat(unrelated.body()).isEqualTo("B");
                original = client.sendAsync(request(gate, "original"), HttpResponse.BodyHandlers.ofString());
                held.requireProviderResponse(Duration.ofSeconds(5));
                assertThat(original.isDone()).isFalse();
            }
            assertThat(original.get(5, TimeUnit.SECONDS).body()).isEqualTo("A");
            assertThat(requests).containsExactly("replacement|bytes=0-0", "original|bytes=0-0");
        } finally {
            backend.stop(0);
        }
    }

    private static HttpRequest request(VersionedS3ReadGate gate, String version) {
        return HttpRequest.newBuilder(gate.endpoint().resolve("/bucket/media?versionId=" + version))
                .header("Range", "bytes=0-0").timeout(Duration.ofSeconds(10)).GET().build();
    }
}
