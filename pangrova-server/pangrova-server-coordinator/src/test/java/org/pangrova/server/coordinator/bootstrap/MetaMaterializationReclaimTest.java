package org.pangrova.server.coordinator.bootstrap;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.security.api.secret.SecretResolver;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaMaterializationReclaimTest {
    private static final Map<String, String> PROPERTIES = Map.of(
            "warehouse", "s3://fixture-bucket/warehouse",
            "native.storage.s3.endpoint", "https://fixture.invalid", "native.storage.s3.region", "us-west-1",
            "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true",
            "native.storage.s3.access-key", "fixture", "native.storage.s3.secret-key", "fixture");
    private static final SecretResolver SECRETS = ignored -> "fixture";

    @Test
    void interruptedOwnerLeavesOnlyAnExactObservationForTheNextOwner() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        try {
            var properties = new HashMap<>(PROPERTIES);
            properties.put("native.storage.s3.endpoint", "http://127.0.0.1:" + server.getAddress().getPort());
            properties.put("native.storage.s3.tls-enabled", "false");
            var root = MetaRefreshStorage.root(properties, "tenant", "refresh");
            var route = CatalogMetadataLocation.s3(properties, SECRETS, "tenant", root,
                    ExactSourceReadContract.ICEBERG_REVISION_PROFILE);
            var bytes = "metadata".getBytes(StandardCharsets.UTF_8);
            String path = "metadata/v2.metadata.json";
            var revision = route.exactRevision(path, "version-2", bytes.length);
            var receipt = new MetadataReceipt(root + "/" + path, revision, Sha256Digests.sha256Hex(bytes));
            var calls = new CopyOnWriteArrayList<String>();
            server.createContext("/", exchange -> {
                try (exchange) {
                    var target = "/fixture-bucket/" + revision.objectKey() + "?versionId=version-2";
                    if (!target.equals(exchange.getRequestURI().toString())) {
                        exchange.sendResponseHeaders(400, -1);
                        return;
                    }
                    calls.add(exchange.getRequestMethod());
                    if ("DELETE".equals(exchange.getRequestMethod())) {
                        exchange.sendResponseHeaders(204, -1);
                    } else if (calls.contains("DELETE")) {
                        var missing = "<Error><Code>NoSuchVersion</Code></Error>".getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(404, missing.length);
                        exchange.getResponseBody().write(missing);
                    } else {
                        exchange.getResponseHeaders().set("x-amz-version-id", "version-2");
                        exchange.sendResponseHeaders(200, bytes.length);
                        exchange.getResponseBody().write(bytes);
                    }
                }
            });
            server.start();
            try (var owner = MetaMaterializationReclaim.open(properties, SECRETS, "tenant", "refresh", receipt)) {
                assertThatThrownBy(() -> owner.reclaim(() -> {
                    if (calls.contains("DELETE")) throw new IllegalStateException("owner retired");
                })).hasMessage("owner retired");
                assertThatThrownBy(() -> owner.reclaim(() -> {})).isInstanceOf(IllegalStateException.class);
            }
            try (var recovery = MetaMaterializationReclaim.open(properties, SECRETS, "tenant", "refresh", receipt)) {
                var evidence = recovery.observe(() -> {}).orElseThrow();
                assertThat(evidence.revision()).isEqualTo(revision);
                assertThat(evidence.observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
                assertThatThrownBy(() -> recovery.reclaim(() -> {})).isInstanceOf(IllegalStateException.class);
            }
            assertThat(calls).containsExactly("GET", "DELETE", "GET");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsForeignTenantOtherRefreshAndDataFilesBeforeProviderDiscovery() {
        var original = original("metadata/v1.metadata.json");
        assertThatThrownBy(() -> MetaMaterializationReclaim.open(PROPERTIES, SECRETS, "other", "refresh", original))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MetaMaterializationReclaim.open(PROPERTIES, SECRETS, "tenant", "other", original))
                .isInstanceOf(IllegalArgumentException.class);
        var member = original("data/member.parquet");
        assertThatThrownBy(() -> MetaMaterializationReclaim.open(PROPERTIES, SECRETS, "tenant", "refresh", member))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void sameUriOnDifferentStorageAuthorityCannotRetireOriginal() {
        var original = original("metadata/v1.metadata.json");
        var changed = new HashMap<>(PROPERTIES);
        changed.put("native.storage.s3.endpoint", "https://changed.invalid");
        assertThatThrownBy(() -> MetaMaterializationReclaim.open(changed, SECRETS, "tenant", "refresh", original))
                .isInstanceOf(PangrovaException.class).hasMessageContaining("different storage authority");
    }

    private static MetadataReceipt original(String relative) {
        var root = MetaRefreshStorage.root(PROPERTIES, "tenant", "refresh");
        var route = CatalogMetadataLocation.s3(PROPERTIES, SECRETS, "tenant", root,
                ExactSourceReadContract.ICEBERG_REVISION_PROFILE);
        return new MetadataReceipt(root + "/" + relative, route.exactRevision(relative, "version-1", 7),
                "a".repeat(64));
    }
}
