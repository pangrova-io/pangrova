package org.pangrova.client.http;

import org.pangrova.client.http.file.FileVersion;
import org.pangrova.client.http.file.FileSpace;
import org.pangrova.client.http.file.FileLocation;
import org.pangrova.client.http.enums.ProviderUrlMode;
import org.pangrova.client.http.enums.FileSpaceKind;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.client.http.FileClientTest.Fixture;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.net.UriComponents;

import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.client.http.FileClientTest.LOCATION;
import static org.pangrova.client.http.FileClientTest.VERSION;
import static org.pangrova.client.http.FileClientTest.requireIndependentWorker;
import static org.pangrova.client.http.FileClientTest.json;

class FileUrlClientTest {
    private static final FileLocation STAGE = new FileLocation(
            new FileSpace(FileSpaceKind.STAGE, "media", "raw", "landing"), "音频/a+b & c.wav");
    private static final String STABLE_ID = "00000000-0000-0000-0000-000000000001";
    private static final String BEARER_URL = "https://store.example.test/object?signature=opaque-fixture";

    @Test
    void deleteRequiresExactObservedVersionAndActualNoContentWithoutReplay() throws Exception {
        var calls = new AtomicInteger();
        try (var fixture = new Fixture(exchange -> {
            requireIndependentWorker(exchange);
            assertThat(exchange.getRequestMethod()).isEqualTo("DELETE");
            assertThat(exchange.getRequestURI().getPath()).isEqualTo("/v1/file-space/object");
            var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
            assertThat(body.size()).isEqualTo(1);
            assertThat(body.get("expectedVersion").textValue()).isEqualTo(VERSION);
            if (calls.incrementAndGet() == 1) {
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
            } else json(exchange, 404, Map.of("error", "not found"));
        }, operation -> assertThat(operation).isEqualTo("delete"));
                var rest = fixture.rest(); var files = rest.files(fixture.config(16, Duration.ofSeconds(3)))) {
            var version = new FileVersion(LOCATION, VERSION, 8, null, null);
            assertThatThrownBy(() -> files.delete(null)).isInstanceOf(NullPointerException.class);
            assertThat(fixture.grantCalls).hasValue(0);
            files.delete(version);
            assertThatThrownBy(() -> files.delete(version)).isInstanceOfSatisfying(PangrovaProtocolException.class,
                    failure -> assertThat(failure.httpStatusCode()).isEqualTo(404));
            assertThat(fixture.grantCalls).hasValue(2);
            assertThat(fixture.workerCalls).hasValue(2);
        }
    }

    @Test
    void providerAndStableReceiptsUseOnlyExistingCoordinatorAndAreNeverFollowed() throws Exception {
        var coordinator = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        URI origin = URI.create("http://127.0.0.1:" + coordinator.getAddress().getPort());
        var calls = new AtomicInteger();
        coordinator.createContext("/v1/stages/media/raw/landing/files/", exchange -> {
            calls.incrementAndGet();
            assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer fixture");
            var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
            assertThat(body.get("path").textValue()).isEqualTo(STAGE.path());
            if (exchange.getRequestURI().getPath().endsWith("/presign")) {
                boolean read = body.get("read").booleanValue();
                assertThat(body.get("ttlSeconds").longValue()).isEqualTo(30);
                json(exchange, 200, Map.of("url", BEARER_URL, "path", STAGE.path(),
                        "mode", read ? "presigned-read" : "presigned-write",
                        "expiresAtEpochMillis", Instant.now().plusSeconds(20).toEpochMilli()));
            } else {
                json(exchange, 200, Map.of("url", origin + "/v1/stage-files/" + STABLE_ID
                        + "?path=" + UriComponents.encode(STAGE.path())));
            }
        });
        coordinator.start();
        try (var rest = PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(coordinator.getAddress().getPort())
                .authentication(ClientAuthentication.bearer("fixture")).build();
                var files = rest.files(new FileTransportConfig(Set.of(URI.create("http://127.0.0.1:1")),
                        Duration.ofSeconds(3), 16, null, true))) {
            assertThatThrownBy(() -> files.stageUrl(LOCATION)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> files.presign(STAGE, ProviderUrlMode.READ, 0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(calls).hasValue(0);
            var read = files.presign(STAGE, ProviderUrlMode.READ, 30);
            assertThat(read.uri()).isEqualTo(URI.create(BEARER_URL));
            assertThat(read.mode()).isEqualTo(ProviderUrlMode.READ);
            assertThat(read.toString()).doesNotContain("opaque-fixture");
            assertThat(files.presign(STAGE, ProviderUrlMode.WRITE, 30).mode()).isEqualTo(ProviderUrlMode.WRITE);
            var stable = files.stageUrl(STAGE);
            assertThat(stable.getRawPath()).isEqualTo("/v1/stage-files/" + STABLE_ID);
            assertThat(stable.getRawQuery()).isEqualTo("path=" + UriComponents.encode(STAGE.path()));
            assertThat(calls).hasValue(3);
        } finally {
            coordinator.stop(0);
        }
    }

    @Test
    void unsupportedProviderAndOverlongLifetimeDoNotReturnSuccessfulReceipt() throws Exception {
        var coordinator = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var calls = new AtomicInteger();
        coordinator.createContext("/v1/stages/media/raw/landing/files/presign", exchange -> {
            if (calls.incrementAndGet() == 1) {
                json(exchange, 503, Map.of("error", "provider URL unsupported"));
            } else {
                json(exchange, 200, Map.of("url", BEARER_URL, "path", STAGE.path(), "mode", "presigned-read",
                        "expiresAtEpochMillis", Instant.now().plusSeconds(120).toEpochMilli()));
            }
        });
        coordinator.start();
        try (var rest = PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(coordinator.getAddress().getPort()).build();
                var files = rest.files(new FileTransportConfig(Set.of(URI.create("http://127.0.0.1:1")),
                        Duration.ofSeconds(3), 16, null, true))) {
            assertThatThrownBy(() -> files.presign(STAGE, ProviderUrlMode.READ, 30))
                    .isInstanceOfSatisfying(PangrovaProtocolException.class,
                            failure -> assertThat(failure.httpStatusCode()).isEqualTo(503));
            assertThat(calls).hasValue(1);
            assertThatThrownBy(() -> files.presign(STAGE, ProviderUrlMode.READ, 30))
                    .isInstanceOf(PangrovaProtocolException.class);
            assertThat(calls).hasValue(2);
        } finally {
            coordinator.stop(0);
        }
    }
}
