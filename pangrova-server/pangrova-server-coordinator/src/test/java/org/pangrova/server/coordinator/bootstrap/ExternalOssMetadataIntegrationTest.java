package org.pangrova.server.coordinator.bootstrap;

import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.ConnectorCatalogProperties;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.net.ssl.SSLContext;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exact OSS wire reads and Meta registration evidence. The process suites exercise server admission. */
@Isolated
class ExternalOssMetadataIntegrationTest {
    private static final String TENANT = "observer";
    private static final String BUCKET_ROOT = "oss://external-metadata";
    private static final String TRUST_STORE = "javax.net.ssl.trustStore";
    private static final String TRUST_PASSWORD = "javax.net.ssl.trustStorePassword";
    private static final String TRUST_TYPE = "javax.net.ssl.trustStoreType";
    @TempDir Path temporary;

    @Test
    @Timeout(180)
    void reopensEachOriginalOssMetadataShapeFromItsMetaReceipt() throws Exception {
        exercise(temporary);
    }

    static void exercise(Path directory) throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = OssVersionedObjectFixture.metadataDiscovery(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("oss-observed-metadata", "localhost", false)), bytes -> {
                            var crc = new CRC64();
                            crc.update(bytes, 0, bytes.length);
                            return crc.getValue();
                        })) {
            var tls = TestHttpsEndpoint.trustContext(ca.root());
            Path trustFile = directory.resolve("oss-observed-metadata-trust.jks");
            TestHttpsEndpoint.writeTrustStore(trustFile, ca.root(), "test-fixture".toCharArray());
            var properties = List.of(TRUST_STORE, TRUST_PASSWORD, TRUST_TYPE);
            var originals = properties.stream().map(System::getProperty).toList();
            var previous = SSLContext.getDefault();
            try {
                System.setProperty(TRUST_STORE, trustFile.toString());
                System.setProperty(TRUST_PASSWORD, "test-fixture");
                System.setProperty(TRUST_TYPE, "JKS");
                SSLContext.setDefault(tls);
                verify(wire, "iceberg", List.of("events/metadata/observed.metadata.json"));
                verify(wire, "paimon", List.of("events/snapshot/snapshot-7", "events/schema/schema-0"));
            } finally {
                SSLContext.setDefault(previous);
                for (int index = 0; index < properties.size(); index++) {
                    if (originals.get(index) == null) System.clearProperty(properties.get(index));
                    else System.setProperty(properties.get(index), originals.get(index));
                }
            }
        }
    }

    private static void verify(OssVersionedObjectFixture wire, String format,
            List<String> paths) throws Exception {
        String root = BUCKET_ROOT + "/external-" + format;
        var descriptor = new CatalogDescriptor("external_oss_" + format, CatalogType.CONNECTOR, format,
                CatalogState.ACTIVE, properties(root, wire.endpoint(), format), "", Set.of(TENANT));
        var deployment = MetaExternalMetadata.deployment(descriptor);
        var route = CatalogStorageRoutingContract.externalOssMetadataRoute(descriptor.properties());
        var location = ObjectLocation.forRoot(ExternalTableMetadataFormat.OBSERVATION_PROFILE, StorageType.OSS, root,
                route.endpoint(), route.region(), Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                route.options());
        var exactVersions = new LinkedHashMap<String, String>();
        try (var fixtureWriter = OssObjectStoreAccessorProvider.explicit(location.profile())) {
            var objects = fixtureWriter.accessor(location.profile());
            for (String path : paths) {
                byte[] bytes = content(format, path);
                var created = objects.put(location, path, new ByteArrayInputStream(bytes),
                        bytes.length, "application/octet-stream");
                exactVersions.put(path, created.immutableVersionId());
            }
            wire.clearRequests();
            var now = Instant.now();
            var anchor = new ExecutionAnchor(UUID.randomUUID().toString(), "fixture-host", "fixture-incarnation",
                    1L, now, now.plusSeconds(120));
            var owner = new ExternalMetadataObservation.Owner(anchor, () ->
                    assertThat(Instant.now()).isBefore(anchor.expiresAt()), () ->
                    assertThat(Instant.now()).isBefore(anchor.expiresAt()));
            var key = new SourceTableKey(TENANT, new SchemaTableName("db", "events"));
            long budget = 2L * paths.stream().mapToInt(path -> content(format, path).length).sum();
            var intent = new ExternalMetadataObservation.Intent(key, UUID.randomUUID().toString(), format, root,
                    root + "/" + paths.get(0), 7, location, budget, System.currentTimeMillis() + 30_000);
            var writes = new ArrayList<org.pangrova.metastore.client.ExternalRegistrationClient.Registration>();
            var actions = new ArrayList<Boolean>();
            ExternalMetadataObservation.Publication capture = (row, register, execution, current) -> {
                current.run();
                assertThat(execution).isEqualTo(anchor);
                actions.add(register);
                writes.add(MetaExternalMetadata.encode(descriptor, row));
            };
            var first = new ExternalMetadataObservation(deployment, ignored -> Optional.empty(), Optional.of(capture));
            var selected = first.observeAndRegister(intent, formatShape(format, paths), owner);
            assertThat(actions).containsExactly(true);
            var receipt = writes.get(0);
            assertThat(receipt.snapshot().registrationProvider()).isEqualTo(format);
            var restored = MetaExternalMetadata.decode(descriptor, key, receipt);
            assertThat(restored.sameRegistration(selected)).isTrue();
            var replay = new ExternalMetadataObservation(deployment, requested -> {
                assertThat(requested).isEqualTo(key);
                return Optional.of(restored);
            }, Optional.of(capture));
            assertThat(selected.datasetUri()).isEqualTo(root + "/events");
            assertThat(selected.version()).isEqualTo(7);
            assertInitialReads(wire, exactVersions);

            // Advance current storage independently at the same original literal key. Reopen must use its old version.
            for (String path : paths) {
                var replacement = "new fixture version".getBytes(StandardCharsets.UTF_8);
                var next = objects.put(location, path, new ByteArrayInputStream(replacement),
                        replacement.length, "application/octet-stream");
                assertThat(next.immutableVersionId()).isNotEqualTo(exactVersions.get(path));
            }
            wire.clearRequests();
            var reopened = replay.observeAndRegister(intent, formatShape(format, paths), owner);
            assertThat(reopened.sameRegistration(selected)).isTrue();
            assertThat(wire.requests()).hasSize(paths.size() * 4);
            assertThat(wire.requests()).allSatisfy(request -> {
                assertThat(request.method()).isIn("HEAD", "GET");
                assertThat(request.query()).startsWith("versionId=");
                assertThat(exactVersions).anySatisfy((path, version) -> {
                    assertThat(request.path()).endsWith("/" + path);
                    assertThat(request.query()).isEqualTo("versionId=" + version);
                });
            });
            wire.clearRequests();
            var wrong = new SourceTableKey("other", key.table());
            assertThatThrownBy(() -> MetaExternalMetadata.decode(descriptor, wrong, receipt))
                    .isInstanceOf(SecurityException.class);
            ExternalMetadataObservation.requireRetirement(reopened, format, deployment);
            replay.unregisterExternal(reopened, anchor, owner.requireLocal());
            assertThat(actions).containsExactly(true, true, false);
            assertThat(writes).containsExactly(receipt, receipt, receipt);
            assertThat(wire.requests()).isEmpty();
        }
    }

    private static void assertInitialReads(OssVersionedObjectFixture wire, Map<String, String> versions) {
        assertThat(wire.requests()).hasSize(versions.size() * 4);
        assertThat(wire.requests().stream().filter(r -> r.query() == null).toList()).hasSize(versions.size())
                .allSatisfy(request -> assertThat(request.method()).isEqualTo("HEAD"));
        assertThat(wire.requests().stream().filter(r -> "GET".equals(r.method())).toList())
                .hasSize(versions.size() * 2).allSatisfy(request -> assertThat(versions).anySatisfy((path, version) -> {
                    assertThat(request.path()).endsWith("/" + path);
                    assertThat(request.query()).isEqualTo("versionId=" + version);
                }));
    }

    /** Deterministic fixture format shape; official Iceberg/Paimon SDK decoding is tested by its own artifact. */
    private static ExternalTableMetadataFormat formatShape(String format, List<String> paths) {
        return (selection, reader) -> {
            var receipts = new ArrayList<MetadataReceipt>();
            for (String path : paths) {
                byte[] expected = content(format, path);
                var object = selection.read(reader, selection.externalRoot() + "/" + path, expected.length);
                assertThat(object.bytes()).isEqualTo(expected);
                receipts.add(object.receipt());
            }
            return selection.observed(selection.externalRoot() + "/events", Sha256Digests.sha256Hex(format),
                    Optional.empty(), "fixed-version-7", receipts);
        };
    }

    private static byte[] content(String format, String path) {
        return ("ordinary metadata fixture " + format + "/" + path).getBytes(StandardCharsets.UTF_8);
    }

    private static Map<String, String> properties(String root, String endpoint, String format) {
        String prefix = ConnectorCatalogProperties.EXTERNAL_OSS_PREFIX;
        return Map.of("warehouse", BUCKET_ROOT + "/managed-" + format, "external_read_root", root,
                "native.storage.oss.endpoint", "https://managed.invalid", "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.path-style-access", "true", "native.storage.oss.tls-enabled", "true",
                prefix + "endpoint", endpoint, prefix + "region", "cn-hangzhou",
                prefix + "path-style-access", "true", prefix + "tls-enabled", "true");
    }
}
