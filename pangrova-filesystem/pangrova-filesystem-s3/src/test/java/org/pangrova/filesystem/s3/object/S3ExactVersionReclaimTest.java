package org.pangrova.filesystem.s3.object;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class S3ExactVersionReclaimTest {
    @Test
    void verifiesExactOldVersionAndNeverDeletesCurrentReplacement() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.accessor.reclaimExactVersion(fixture.location, "data", "old-version",
                    fixture.data.length, Sha256Digests.sha256Hex(fixture.data));
            assertThat(fixture.calls).containsExactly("GET versionId=old-version", "DELETE versionId=old-version",
                    "HEAD versionId=old-version");
            assertThat(fixture.oldExists).isFalse();
            assertThat(fixture.replacementExists).isTrue();
            fixture.accessor.reclaimExactVersion(fixture.location, "data", "old-version",
                    fixture.data.length, Sha256Digests.sha256Hex(fixture.data));
            assertThat(fixture.calls).hasSize(4);
            assertThat(fixture.calls.get(3)).isEqualTo("GET versionId=old-version");
        }
    }

    @Test
    void checksumMismatchAndMissingReceiptNeverDelete() throws Exception {
        try (var fixture = new Fixture()) {
            assertThatThrownBy(() -> fixture.accessor.reclaimExactVersion(fixture.location, "data",
                    "old-version", fixture.data.length, "a".repeat(64))).hasMessageContaining("checksum differs");
            assertThatThrownBy(() -> fixture.accessor.reclaimExactVersion(fixture.location, "data",
                    "null", fixture.data.length, Sha256Digests.sha256Hex(fixture.data))).isInstanceOf(RuntimeException.class);
            assertThat(fixture.calls).containsExactly("GET versionId=old-version");
            assertThat(fixture.oldExists).isTrue();
            assertThat(fixture.replacementExists).isTrue();
        }
    }

    private static final class Fixture implements AutoCloseable {
        final HttpServer server;
        final S3Client client;
        final S3ObjectStoreAccessor accessor;
        final ObjectLocation location;
        final byte[] data = "immutable receipt bytes".getBytes(StandardCharsets.UTF_8);
        final List<String> calls = java.util.Collections.synchronizedList(new ArrayList<>());
        volatile boolean oldExists = true;
        volatile boolean replacementExists = true;

        Fixture() throws Exception {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                try (exchange) {
                    String method = exchange.getRequestMethod();
                    String query = exchange.getRequestURI().getRawQuery();
                    calls.add(method + " " + query);
                    if (!"versionId=old-version".equals(query)) {
                        if (method.equals("DELETE")) {
                            replacementExists = false;
                        }
                        exchange.sendResponseHeaders(400, -1);
                        return;
                    }
                    if (method.equals("DELETE")) {
                        oldExists = false;
                        exchange.sendResponseHeaders(204, -1);
                    } else if (!oldExists) {
                        byte[] error = "<Error><Code>NoSuchVersion</Code></Error>".getBytes(StandardCharsets.UTF_8);
                        if (method.equals("HEAD")) {
                            exchange.sendResponseHeaders(404, -1);
                        } else {
                            exchange.sendResponseHeaders(404, error.length);
                            exchange.getResponseBody().write(error);
                        }
                    } else {
                        exchange.getResponseHeaders().set("x-amz-version-id", "old-version");
                        exchange.getResponseHeaders().set("Content-Length", Integer.toString(data.length));
                        if (method.equals("HEAD")) {
                            exchange.sendResponseHeaders(200, -1);
                        } else {
                            exchange.sendResponseHeaders(200, data.length);
                            exchange.getResponseBody().write(data);
                        }
                    }
                }
            });
            server.start();
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            client = S3Client.builder().endpointOverride(URI.create(endpoint)).region(Region.US_EAST_1)
                    .forcePathStyle(true).credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create("fixture", "fixture-secret"))).build();
            accessor = new S3ObjectStoreAccessor(client);
            location = new ObjectLocation(new StorageProfile("fixture", StorageType.S3, "bucket",
                    "generation", endpoint, "us-east-1", Map.of(), Map.of("path-style-access", "true")), "generation");
        }

        @Override
        public void close() {
            client.close();
            server.stop(0);
        }
    }
}
