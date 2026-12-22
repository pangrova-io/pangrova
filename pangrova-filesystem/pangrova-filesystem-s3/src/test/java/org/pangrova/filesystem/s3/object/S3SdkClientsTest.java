package org.pangrova.filesystem.s3.object;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;

import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class S3SdkClientsTest {
    @Test
    void freshOfficialSyncAndAsyncClientsUseSameExplicitSessionAndPathRoute() throws Exception {
        var observed = new CopyOnWriteArrayList<String>();
        var server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                observed.add(exchange.getRequestURI().getPath() + " "
                        + exchange.getRequestHeaders().getFirst("Authorization") + " "
                        + exchange.getRequestHeaders().getFirst("X-Amz-Security-Token"));
                exchange.getResponseHeaders().set("Content-Length", "1");
                exchange.getResponseHeaders().set("Last-Modified", "Wed, 01 Jan 2020 00:00:00 GMT");
                exchange.sendResponseHeaders(200, -1);
            }
        });
        server.start();
        var profile = profile("http://localhost:" + server.getAddress().getPort());
        var explicit = S3SdkClients.explicit(profile);
        try (var sync = explicit.sync(); var async = explicit.async()) {
            sync.headObject(request -> request.bucket(profile.bucket()).key("warehouse/a"));
            async.headObject(request -> request.bucket(profile.bucket()).key("warehouse/a"))
                    .get(10, TimeUnit.SECONDS);
            assertThat(observed).hasSize(2).allSatisfy(request ->
                    assertThat(request).startsWith("/bucket/warehouse/a AWS4-HMAC-SHA256")
                            .contains("access", "us-east-1").endsWith(" session-token"));
            assertThat(explicit.toString()).doesNotContain("secret-value", "session-token");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void explicitAuthorityCannotFallbackAndPresignUsesConfiguredCustomOriginPathStyle() {
        for (String endpoint : List.of("", "ftp://invalid", "https://user@host", "https://host/path")) {
            assertThatThrownBy(() -> S3SdkClients.explicit(profile(endpoint))).isInstanceOf(RuntimeException.class);
        }
        var profile = profile("https://storage.example.test");
        try (var owner = new S3ObjectStoreAccessorProvider(AnonymousCredentialsProvider.create())) {
            URI signed = URI.create(owner.accessor(profile).presign(
                    new org.pangrova.filesystem.api.object.ObjectLocation(profile, "warehouse"),
                    "a", Duration.ofMinutes(1), true).url());
            assertThat(signed.getHost()).isEqualTo("storage.example.test");
            assertThat(signed.getPath()).isEqualTo("/bucket/warehouse/a");
        }
        var missing = new StorageProfile("test", StorageType.S3, "bucket", "warehouse",
                profile.endpoint(), profile.region(), Map.of(), profile.options());
        assertThatThrownBy(() -> S3SdkClients.explicit(missing)).hasMessageContaining("Incomplete explicit");
    }

    @Test
    void actualBorrowedClientMustMatchDeclaredBucketAddressing() {
        var profile = profile("https://storage.example.test");
        try (var mismatched = S3ClientRoutes.syncBuilder(profile.region(), URI.create(profile.endpoint()),
                false, AnonymousCredentialsProvider.create()).build()) {
            assertThatThrownBy(() -> S3ClientRoutes.requireRoute(mismatched, profile))
                    .hasMessageContaining("bucket addressing differs");
        }
        try (var matched = S3ClientRoutes.openSync(S3ClientRoutes.syncBuilder(profile.region(),
                URI.create(profile.endpoint()), true, AnonymousCredentialsProvider.create()), profile)) {
            S3ClientRoutes.requireRoute(matched, profile);
        }
    }

    @Test
    void ambientEndpointCannotMasqueradeAsDefaultRouteInAnActualFreshJvm() throws Exception {
        var executable = java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java");
        var launch = new ProcessBuilder(executable.toString(), "-cp", System.getProperty("java.class.path"),
                AmbientProbe.class.getName()).redirectErrorStream(true);
        var env = launch.environment();
        env.put("AWS_ENDPOINT_URL_S3", "http://ambient.invalid");
        env.remove("AWS_ENDPOINT_URL");
        env.remove("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS");
        env.put("AWS_USE_DUALSTACK_ENDPOINT", "false");
        env.put("AWS_USE_FIPS_ENDPOINT", "false");
        Process process = launch.start();
        try {
            assertThat(process.waitFor(20, TimeUnit.SECONDS)).isTrue();
            String output = new String(process.getInputStream().readAllBytes(),
                    java.nio.charset.StandardCharsets.UTF_8);
            assertThat(process.exitValue()).withFailMessage(output).isZero();
            assertThat(output).contains("undeclared-override-rejected", "explicit-route-preserved");
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    /** Runs in a real fresh SDK process without making any HTTP request or loading ambient credentials. */
    public static final class AmbientProbe {
        public static void main(String[] ignored) {
            var implicit = profile("");
            try (var client = S3ClientRoutes.syncBuilder(implicit.region(), null, true,
                    AnonymousCredentialsProvider.create()).build()) {
                assertThat(client.serviceClientConfiguration().endpointOverride())
                        .contains(URI.create("http://ambient.invalid"));
                assertThatThrownBy(() -> S3ClientRoutes.requireRoute(client, implicit))
                        .hasMessageContaining("endpoint or region differs");
            }
            assertThatThrownBy(() -> S3ClientRoutes.openSync(S3ClientRoutes.syncBuilder(
                    implicit.region(), null, true, AnonymousCredentialsProvider.create()), implicit))
                    .hasMessageContaining("endpoint or region differs");
            System.out.println("undeclared-override-rejected");
            var explicit = profile("https://storage.example.test");
            try (var client = S3ClientRoutes.openSync(S3ClientRoutes.syncBuilder(
                    explicit.region(), URI.create(explicit.endpoint()), true, AnonymousCredentialsProvider.create()),
                    explicit)) {
                S3ClientRoutes.requireRoute(client, explicit);
            }
            System.out.println("explicit-route-preserved");
        }
    }

    private static StorageProfile profile(String endpoint) {
        return new StorageProfile("test", StorageType.S3, "bucket", "warehouse", endpoint, "us-east-1",
                Map.of("access-key-id", "access", "secret-access-key", "secret-value",
                        "session-token", "session-token"),
                Map.of("path-style-access", "true"));
    }
}
