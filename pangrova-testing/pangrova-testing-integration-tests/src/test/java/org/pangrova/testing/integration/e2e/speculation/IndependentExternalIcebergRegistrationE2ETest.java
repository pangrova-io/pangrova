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
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcExternalTableMetadata;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testfixtures.iceberg.MixedIcebergOssSdkFixture;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@E2ETest
@Tag("native-runtime-owner")
class IndependentExternalIcebergRegistrationE2ETest extends ContainerTestBase {
    private static final String CATALOG = "v161_oss_fixture";
    private static final String ROOT = "oss://v161-fixture/external";
    private static final String TABLE_ROOT = ROOT + "/events";
    private static final String ACCESS = "fixture-access";
    private static final String SECRET = "fixture-secret";
    private static final Map<String, String> FIXTURE_ENV = Map.of(
            "PANGROVA_TEST_V161_OSS_ACCESS", ACCESS, "PANGROVA_TEST_V161_OSS_SECRET", SECRET);
    @TempDir Path directory;

    @Test
    @Timeout(420)
    void authenticatedRegisterFreezesExactOssMixedDeleteSnapshot() throws Exception {
        var artifacts = LocalRuntimeArtifacts.fromRequiredProperties();
        try (var ca = new TestTlsAuthority(directory);
                var wire = OssVersionedObjectFixture.metadataDiscovery(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("v161-registration-oss", "localhost", false)), bytes -> {
                            var crc = new CRC64();
                            crc.update(bytes, 0, bytes.length);
                            return crc.getValue();
                        });
                var provider = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider(ACCESS, SECRET),
                        TestHttpsEndpoint.trustContext(ca.root()));
                var processes = new IndependentLocalProcesses()) {
            try {
                exercise(artifacts, ca, wire, provider, processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Local diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private void exercise(LocalRuntimeArtifacts artifacts, TestTlsAuthority ca, OssVersionedObjectFixture wire,
            OssObjectStoreAccessorProvider provider, IndependentLocalProcesses processes) throws Exception {
        Path trust = directory.resolve("coordinator-oss.jks");
        TestHttpsEndpoint.writeTrustStore(trust, ca.root(), "test-fixture".toCharArray());
        processes.allowCatalog(CATALOG, "db");
        processes.configureExternalRegistrationTls(trust, FIXTURE_ENV);
        processes.startCoordinatorAndFirstWorker();
        processes.command("CREATE CATALOG " + CATALOG + " WITH ('connector' = 'iceberg', 'type' = 'jdbc', "
                + "'uri' = " + literal(processes.hostJdbcUrl()) + ", 'jdbc.user' = 'pangrova', "
                + "'jdbc.password' = 'pangrova_test', 'jdbc.schema-version' = 'V1', 'warehouse' = "
                + literal(Files.createDirectory(directory.resolve("managed")).toString())
                + ", 'external_read_root' = " + literal(ROOT)
                + ", 'external.storage.oss.endpoint' = " + literal(wire.endpoint())
                + ", 'external.storage.oss.region' = 'cn-hangzhou', "
                + "'external.storage.oss.path-style-access' = 'true', 'external.storage.oss.tls-enabled' = 'true', "
                + "'external.storage.oss.access-key' = '${ENV:PANGROVA_TEST_V161_OSS_ACCESS}', "
                + "'external.storage.oss.secret-key' = '${ENV:PANGROVA_TEST_V161_OSS_SECRET}')",
                ResultProtocol.GRPC_TLS);
        processes.command("CREATE SCHEMA " + CATALOG + ".db", ResultProtocol.GRPC_TLS);
        DataSource db = processes.metadataDataSource();
        var descriptor = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor(CATALOG).orElseThrow();
        var deployment = new SourceCatalogDeployment(CATALOG, descriptor.incarnationId(), descriptor.revision());
        var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "events"));
        var route = CatalogStorageRoutingContract.externalOssMetadataRoute(descriptor.properties());
        var location = ObjectLocation.forRoot(JdbcExternalTableMetadata.PROFILE, StorageType.OSS, TABLE_ROOT,
                route.endpoint(), route.region(), Map.of("access-key-id", ACCESS, "secret-access-key", SECRET),
                route.options());
        var staging = new MixedIcebergOssSdkFixture.StagedFileIO(directory.resolve("sdk-seed"), TABLE_ROOT);
        var declarations = org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec.encode(
                org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec.decode(Map.of()));
        var seed = MixedIcebergOssSdkFixture.publishSnapshot(staging, provider.accessor(location.profile()), location,
                declarations);
        var measured = ExternalIcebergRegistrationEvidence.measure(artifacts, descriptor, key, seed, provider,
                FIXTURE_ENV, directory.resolve("exact-oss-measurements.json"));
        var registry = readOnlyRegistry(db, deployment);
        assertThat(registry.loadExternal(key)).isEmpty();
        processes.restartForExternalIcebergRegistration(measured.canonicalInventory(), measured.measuredReport(),
                measured.artifact(), measured.budget());
        wire.clearRequests();
        var receipt = processes.command("REGISTER TABLE " + CATALOG + ".db.events LOCATION "
                + literal(seed.metadataUri()) + " VERSION " + seed.snapshotId(), ResultProtocol.GRPC_TLS);
        assertThat(receipt.queryId()).isNotBlank();
        var original = registry.externalTableMetadata().selectReadClosure(key, seed.snapshotId()).orElseThrow();
        assertThat(original.deployment()).isEqualTo(deployment);
        assertThat(original.key()).isEqualTo(key);
        assertThat(original.tableUuid().toString()).isEqualTo(seed.tableUuid());
        assertThat(original.tableRoot()).isEqualTo(TABLE_ROOT);
        assertThat(original.metadataUri()).isEqualTo(seed.metadataUri());
        assertThat(original.sequence()).isEqualTo(seed.sequenceNumber());
        assertThat(original.members()).containsExactlyInAnyOrderElementsOf(measured.members());
        var row = registry.loadExternal(key).orElseThrow();
        assertThat(row.payload()).containsExactly(measured.canonicalInventory());
        assertThat(original.registrationSha256()).isEqualTo(Sha256Digests.sha256Hex(row.payload()));
        assertThat(wire.requests()).allSatisfy(request -> assertThat(request.method()).isIn("HEAD", "GET"));
        assertThat(measured.members()).allSatisfy(member -> assertThat(wire.requests()).anySatisfy(request -> {
            assertThat(request.method()).isEqualTo("GET");
            assertThat(request.path()).endsWith("/" + member.revision().objectKey());
            assertThat(request.query()).isEqualTo("versionId=" + member.revision().versionId());
        }));

        // A signed registration permits neither live Worker to read the mixed-delete snapshot.
        processes.startSecondWorker();
        assertThat(processes.pid("local-worker-2")).isNotEqualTo(processes.pid("local-worker-1"));
        wire.clearRequests();
        String sql = "SELECT id, label FROM " + CATALOG + ".db.events";
        assertThat(processes.executeSql(sql, ResultProtocol.GRPC_TLS).exitCode()).isNotZero();
        assertThat(wire.requests()).isEmpty();

        var plan = ExternalIcebergRegistrationEvidence.plan(artifacts, descriptor, original, measured, seed,
                staging, directory);
        processes.restartForExternalIcebergRead(plan, ca.root());
        var reopened = readOnlyRegistry(processes.metadataDataSource(), deployment).externalTableMetadata()
                .selectReadClosure(key, seed.snapshotId()).orElseThrow();
        assertThat(reopened).isEqualTo(original);

        wire.clearRequests();
        var read = processes.query(sql, ResultProtocol.GRPC_TLS);
        assertThat(IndependentLocalProcesses.outputRows(read.output())).containsExactly(List.of("1", "row-1"));
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var rows = statement.executeQuery(sql)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(1L);
            assertThat(rows.getString(2)).isEqualTo("row-1");
            assertThat(rows.next()).isFalse();
        }
        verifyBoundReads(processes);
        assertThat(wire.requests()).allSatisfy(request -> assertThat(request.method()).isIn("HEAD", "GET"));
        for (var uri : List.of(seed.dataUri(), seed.deleteUri(), seed.equalityUri())) {
            var revision = seed.receipts().get(uri);
            assertThat(wire.requests()).anySatisfy(request -> {
                assertThat(request.method()).isEqualTo("GET");
                assertThat(request.authorization()).isEqualTo("NATIVE_OSS_PRESIGNED");
                assertThat(request.bytes()).isPositive();
                assertThat(request.path()).endsWith("/" + revision.objectKey());
                assertThat(request.query()).isEqualTo("versionId=" + revision.versionId());
            });
        }
        wire.clearRequests();
        var released = processes.command("UNREGISTER TABLE " + CATALOG + ".db.events", ResultProtocol.GRPC_TLS);
        assertThat(released.queryId()).isNotBlank();
        assertThat(registry.loadExternal(key)).isEmpty();
        assertThat(registry.externalTableMetadata().selectReadClosure(key, seed.snapshotId())).isEmpty();
        try (var connection = processes.openJdbc(); var statement = connection.createStatement()) {
            assertThatThrownBy(() -> statement.execute(sql)).isInstanceOf(java.sql.SQLException.class);
        }
        assertThat(wire.requests()).isEmpty();
        var accessor = provider.accessor(location.profile());
        for (var entry : seed.receipts().entrySet()) {
            var revision = entry.getValue();
            var expected = Files.readAllBytes(staging.local(entry.getKey()));
            assertThat(revision.sizeBytes()).isEqualTo(expected.length);
            try (var input = accessor.openRevisionRange(location, revision, 0, revision.sizeBytes())) {
                assertThat(input.readNBytes(expected.length + 1)).containsExactly(expected);
            }
            assertThat(wire.requests()).anyMatch(request -> request.method().equals("GET")
                    && request.path().endsWith("/" + revision.objectKey())
                    && ("versionId=" + revision.versionId()).equals(request.query()));
        }
        org.slf4j.LoggerFactory.getLogger(getClass()).info(
                "External Iceberg REGISTER={} SELECT={} UNREGISTER={} snapshot={} registration={} split={}",
                receipt.queryId(), read.queryId(), released.queryId(), seed.snapshotId(), original.registrationSha256(),
                LocalRuntimeArtifacts.hash(plan.planningReport()));
    }

    private static void verifyBoundReads(IndependentLocalProcesses processes) throws Exception {
        // All physical rows, including the newer unregistered id 99, match this predicate.
        String sql = "SELECT id FROM " + CATALOG + ".db.events WHERE id >= ?";
        List<Object> bindings = List.of(1L);
        long deadline = System.currentTimeMillis() + java.time.Duration.ofMinutes(1).toMillis();
        String queryId;
        try (var http = processes.coordinatorClientBuilder().build()) {
            var result = http.beginQuery(sql, bindings, Map.of());
            queryId = result.submission().queryId();
            try (var rows = http.openResult(ProcessQueryResults.awaitResult(result, deadline), deadline)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.value(0)).isEqualTo(1L);
                assertThat(rows.next()).isFalse();
            }
        }
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python != null) {
            var installed = processes.verifyInstalledSqlBinding(Path.of(python), sql, bindings, 1L);
            assertThat(installed).isNotBlank().isNotEqualTo(queryId);
            org.slf4j.LoggerFactory.getLogger(IndependentExternalIcebergRegistrationE2ETest.class)
                    .info("External Iceberg bound reads HTTP={} Python={}", queryId, installed);
        }
    }

    private static String literal(String value) {
        return "'" + value.replace("'", "''") + "'";
    }

    private static JdbcManagedSourceCatalog readOnlyRegistry(DataSource db, SourceCatalogDeployment deployment) {
        return new JdbcManagedSourceCatalog(db, deployment, ignored -> { throw new AssertionError(); },
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection c, String user, Set<String> names) {
                        throw new AssertionError();
                    }

                    @Override public void requireCurrent(Connection c, String user, List<ModelSnapshot> expected) {
                        throw new AssertionError();
                    }
                }, (c, user, scope) -> { throw new AssertionError(); });
    }
}
