package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.ExternalLanceObservation;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.ExternalLanceReadQualification;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceExternalManifestObservationResult;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A later snapshot and a newer version at each key must not replace the signed original Lance observation. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentExternalLanceRegistrationE2ETest extends ContainerTestBase {
    private static final String CATALOG = "lance_registered";
    private static final String TABLE = CATALOG + ".db.events";
    private static final String ROOT = "oss://lance-external/external";
    private static final String DATASET = ROOT + "/events.lance";
    private static final String ACCESS = "fixture-access";
    private static final String SECRET = "fixture-secret";
    private static final String REGISTER = "REGISTER TABLE " + TABLE + " LOCATION '" + DATASET + "' VERSION 1";
    private static final String SELECT = "SELECT id FROM " + TABLE;
    @TempDir Path directory;

    @Test
    @Timeout(420)
    void originalSdkSnapshotRequiresItsOwnReadGrantAndActiveRegistration() throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = OssVersionedObjectFixture.metadataDiscovery(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("lance-registration", "localhost", false)), bytes -> {
                            var crc = new CRC64();
                            crc.update(bytes, 0, bytes.length);
                            return crc.getValue();
                        });
                var provider = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider(ACCESS, SECRET),
                        TestHttpsEndpoint.trustContext(ca.root()));
                var processes = new IndependentLocalProcesses()) {
            try {
                var location = configure(processes, wire, ca);
                var accessor = provider.accessor(location.profile());
                var seed = publish(location, accessor);
                reject(processes, REGISTER);
                assertThat(active(processes)).isEmpty();
                var report = Files.write(directory.resolve("registration.json"),
                        JsonMapperFactory.shared().writeValueAsBytes(seed));
                long total = seed.original().values().stream().mapToLong(ExactObjectRevision::sizeBytes).sum();
                processes.restartForExternalLanceRegistration(report, Math.multiplyExact(2L, total));
                wire.clearRequests();
                processes.command(REGISTER, ResultProtocol.GRPC_TLS);
                for (var entry : seed.original().entrySet()) {
                    assertThat(wire.requests()).anyMatch(request -> request.method().equals("GET")
                            && request.path().endsWith("/" + entry.getKey())
                            && ("versionId=" + entry.getValue().versionId()).equals(request.query()));
                }
                var registered = active(processes).orElseThrow();
                processes.command(REGISTER, ResultProtocol.GRPC_TLS);
                assertThat(active(processes).orElseThrow()).isEqualTo(registered);
                wire.clearRequests();
                reject(processes, SELECT);
                assertThat(wire.requests()).isEmpty();
                var inventory = inventory(processes, seed, registered);
                processes.restartForExternalLanceRead(inventory, ca.root());
                readOriginal(processes, wire, location, accessor, seed);
                wire.clearRequests();
                processes.command("UNREGISTER TABLE " + TABLE, ResultProtocol.GRPC_TLS);
                assertThat(active(processes)).isEmpty();
                reject(processes, SELECT);
                assertThat(wire.requests()).isEmpty();
                for (var member : seed.original().entrySet()) {
                    assertThat(Sha256Digests.sha256Hex(read(accessor, location, member.getValue())))
                            .isEqualTo(seed.digests().get(member.getKey()));
                }
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Local diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private ObjectLocation configure(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            TestTlsAuthority ca) throws Exception {
        Path trust = directory.resolve("lance-oss.jks");
        TestHttpsEndpoint.writeTrustStore(trust, ca.root(), "test-fixture".toCharArray());
        processes.allowCatalog(CATALOG, "db");
        processes.configureExternalRegistrationTls(trust, Map.of(
                "PANGROVA_TEST_V161_OSS_ACCESS", ACCESS, "PANGROVA_TEST_V161_OSS_SECRET", SECRET));
        processes.enableOrdinaryWriteReceipts();
        processes.startCoordinatorAndFirstWorker();
        var warehouse = Files.createDirectory(directory.resolve("managed")).toString();
        processes.command("CREATE CATALOG " + CATALOG + " WITH ('connector' = 'lance', 'warehouse' = '"
                + warehouse + "', 'external_read_root' = '" + ROOT
                + "', 'external.storage.oss.endpoint' = '" + wire.endpoint()
                + "', 'external.storage.oss.region' = 'cn-hangzhou', "
                + "'external.storage.oss.path-style-access' = 'true', 'external.storage.oss.tls-enabled' = 'true', "
                + "'external.storage.oss.access-key' = '${ENV:PANGROVA_TEST_V161_OSS_ACCESS}', "
                + "'external.storage.oss.secret-key' = '${ENV:PANGROVA_TEST_V161_OSS_SECRET}')",
                ResultProtocol.GRPC_TLS);
        processes.command("CREATE SCHEMA " + CATALOG + ".db", ResultProtocol.GRPC_TLS);
        var descriptor = new PostgresCatalogDeploymentRepository(processes.metadataDataSource())
                .getCatalogDescriptor(CATALOG).orElseThrow();
        var route = CatalogStorageRoutingContract.externalOssMetadataRoute(descriptor.properties());
        return ObjectLocation.forRoot(ExternalLanceObservation.PROFILE, StorageType.OSS, DATASET,
                route.endpoint(), route.region(), Map.of("access-key-id", ACCESS, "secret-access-key", SECRET),
                route.options());
    }

    private record Seed(long expected, String manifest, String data, Map<String, ExactObjectRevision> original,
            Map<String, String> digests) {}

    private Seed publish(ObjectLocation location, ObjectStoreAccessor accessor) throws Exception {
        // The metadata-only Lance 14 sample omits the transaction named by its manifest.
        // Register a complete original SDK snapshot, including its transaction object.
        var root = directory.resolve("external.lance");
        var log = directory.resolve("external-sdk.log");
        var python = System.getProperty("pangrova.e2e.lance.python", "python3");
        var producer = new ProcessBuilder(python, "-I", "-c", """
                import lance, pyarrow as pa, sys
                assert lance.__version__ == "15.0.0"
                lance.write_dataset(pa.table({"id": pa.array([7], type=pa.int64())}), sys.argv[1],
                                    enable_v2_manifest_paths=True)
                ds = lance.dataset(sys.argv[1], version=1)
                assert ds.version == 1 and ds.to_table().to_pylist() == [{"id": 7}]
                """, root.toString()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertThat(producer.waitFor(60, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(producer.exitValue()).as("Independent Lance writer: %s", Files.readString(log)).isZero();
        } finally {
            if (producer.isAlive()) producer.destroyForcibly();
        }
        var original = new LinkedHashMap<String, ExactObjectRevision>();
        var digests = new LinkedHashMap<String, String>();
        try (var files = Files.walk(root)) {
            for (var file : files.filter(Files::isRegularFile).sorted().toList()) {
                var relative = root.relativize(file).toString();
                if (relative.equals("_versions/latest_version_hint.json")) continue;
                byte[] bytes = Files.readAllBytes(file);
                var put = accessor.putReservedRevision(location, relative, new ByteArrayInputStream(bytes),
                        bytes.length, "application/octet-stream");
                assertThat(read(accessor, location, put)).isEqualTo(bytes);
                original.put(relative, put);
                digests.put(relative, Sha256Digests.sha256Hex(bytes));
            }
        }
        var members = List.copyOf(original.keySet());
        assertThat(members).hasSize(3);
        assertThat(members.get(0)).startsWith("_transactions/").endsWith(".txn");
        assertThat(members.get(1)).isEqualTo("_versions/18446744073709551614.manifest");
        assertThat(members.get(2)).startsWith("data/").endsWith(".lance");
        return new Seed(7L, members.get(1), members.get(2), original, digests);
    }

    private static ExternalLanceReadQualification.Inventory inventory(IndependentLocalProcesses processes,
            Seed seed, byte[] evidence) throws Exception {
        var descriptor = new PostgresCatalogDeploymentRepository(processes.metadataDataSource())
                .getCatalogDescriptor(CATALOG).orElseThrow();
        var deployment = new SourceCatalogDeployment(CATALOG, descriptor.incarnationId(), descriptor.revision());
        var catalog = new SourceCatalogDeclaration(deployment, descriptor.provider(), descriptor.properties(),
                descriptor.allowedTenants(), descriptor.storageContract());
        var binding = CatalogExecutionBinding.newBuilder().setConnectorProvider(descriptor.provider())
                .setCatalogName(CATALOG).setCatalogRevision(deployment.revision())
                .setCatalogIncarnationId(deployment.incarnation())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(catalog)).build();
        var recorded = JsonMapperFactory.shared().readValue(evidence, ExternalLanceObservation.class);
        assertThat(recorded.deployment()).isEqualTo(deployment);
        var row = recorded.registration();
        assertThat(row.version()).isOne();
        assertThat(row.datasetUri()).isEqualTo(DATASET);
        var result = LanceExternalManifestObservationResult.parseFrom(row.payload());
        assertThat(result.getRequiredRelativePathsList()).containsExactlyElementsOf(seed.original().keySet());
        assertThat(result.getReadDeclaration().getFieldsCount()).isOne();
        assertThat(result.getReadDeclaration().getFields(0).getName()).isEqualTo("id");
        assertThat(result.getReadDeclaration().getFields(0).getSqlType()).isEqualTo("BIGINT");
        assertThat(recorded.objects()).hasSize(3).allSatisfy(member -> {
            String path = member.uri().substring(DATASET.length() + 1);
            var original = seed.original().get(path);
            assertThat(member.namespaceId()).isEqualTo(original.scopeSha256());
            assertThat(member.version()).isEqualTo(original.versionId());
            assertThat(member.sha256()).isEqualTo(seed.digests().get(path));
            assertThat(member.bytes()).isEqualTo(original.sizeBytes());
        });
        return new ExternalLanceReadQualification.Inventory(deployment, Sha256Digests.sha256Hex(binding.toByteArray()),
                ROOT, row, Sha256Digests.sha256Hex(evidence), recorded.objects());
    }

    private static void readOriginal(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            ObjectLocation location, ObjectStoreAccessor accessor, Seed seed) throws Exception {
        var originals = new LinkedHashMap<String, String>();
        for (var entry : seed.original().entrySet()) {
            String version = entry.getValue().versionId();
            String path = wire.currentObjects().stream().filter(item -> item.version().equals(version))
                    .findFirst().orElseThrow().path();
            // Registration verifies the transaction too. Only the manifest and DATA belong to a scan.
            if (entry.getKey().equals(seed.manifest()) || entry.getKey().equals(seed.data())) {
                originals.put(path, version);
            }
            byte[] replacement = new byte[16];
            var changed = accessor.putReservedRevision(location, entry.getKey(),
                    new ByteArrayInputStream(replacement), replacement.length, "application/octet-stream");
            assertThat(changed.versionId()).isNotEqualTo(version);
        }
        assertThat(originals).hasSize(2);
        wire.clearRequests();
        var result = processes.query(SELECT, ResultProtocol.GRPC_TLS);
        assertThat(IndependentLocalProcesses.outputRows(result.output()))
                .containsExactly(List.of(Long.toString(seed.expected())));
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var rows = statement.executeQuery(SELECT)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(seed.expected());
            assertThat(rows.next()).isFalse();
        }
        assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
            assertThat(originals).containsKey(request.path());
            assertThat(request.authorization()).isEqualTo("NATIVE_OSS_PRESIGNED");
            assertThat(request.query()).isEqualTo("versionId=" + originals.get(request.path()));
        });
        for (var path : originals.keySet()) {
            assertThat(wire.requests()).anyMatch(request -> request.path().equals(path)
                    && request.method().equals("GET"));
        }
        String dataPath = originals.keySet().stream().filter(path -> path.endsWith(seed.data()))
                .findFirst().orElseThrow();
        wire.clearRequests();
        try (var missing = wire.withdraw(dataPath, originals.get(dataPath))) {
            reject(processes, SELECT);
            assertThat(wire.requests()).anyMatch(request -> request.path().equals(dataPath))
                    .allSatisfy(request -> assertThat(request.query())
                            .isEqualTo("versionId=" + originals.get(request.path())));
        }
    }

    private static Optional<byte[]> active(IndependentLocalProcesses processes) throws SQLException {
        try (var connection = processes.metadataDataSource().getConnection();
                var query = connection.prepareStatement("""
                        SELECT e.evidence FROM external_source_registrations r
                        JOIN external_lance_registration_evidence e
                          USING (catalog_name, catalog_incarnation, tenant_id, registration_id)
                        WHERE catalog_name=? AND tenant_id=? AND schema_name='db' AND table_name='events'
                        """)) {
            query.setString(1, CATALOG);
            query.setString(2, ProcessSecurityAuthority.TENANT);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                var evidence = rows.getBytes(1);
                assertThat(rows.next()).isFalse();
                return Optional.of(evidence);
            }
        }
    }

    private static void reject(IndependentLocalProcesses processes, String sql) throws Exception {
        try (var connection = processes.openJdbc(); var statement = connection.createStatement()) {
            assertThatThrownBy(() -> statement.execute(sql)).isInstanceOf(SQLException.class);
        }
    }

    private static byte[] read(ObjectStoreAccessor accessor, ObjectLocation location, ExactObjectRevision revision)
            throws java.io.IOException {
        try (var input = accessor.openRevisionRange(location, revision, 0, revision.sizeBytes())) {
            var bytes = input.readNBytes(Math.toIntExact(revision.sizeBytes() + 1));
            assertThat(bytes.length).isEqualTo(revision.sizeBytes());
            return bytes;
        }
    }
}
