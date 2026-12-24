package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.aliyun.sdk.service.oss2.utils.Md5Utils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.testing.integration.catalog.LanceOssTensorSdkObservation;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Original linked OSS Native production read; test fixture signatures never qualify a deployed release. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentOssLanceTensorDatasetE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String SOURCE = "dataset_lance.default.reference_source";
    private static final String DATASET = "spec_catalog.default.reference_dataset";
    private static final String API = "/v1/training-datasets/spec_catalog/default/reference_dataset/versions/1";

    @Test
    void originalOssTensorFlightRequiresIndependentRoleAndSurvivesAppendAndRetirement(@TempDir Path root)
            throws Exception {
        verify(root, false);
    }

    @Test
    void originalEmptyOssTensorFlightHasSchemaAndNoProviderDataRead(@TempDir Path root) throws Exception {
        verify(root, true);
    }

    private void verify(Path root, boolean empty) throws Exception {
        assertThat(System.getProperty("pangrova.e2e.dataset.python")).isNotBlank();
        try (var ca = new TestTlsAuthority(root);
             var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                     ca.root(), ca.issue("lance-tensor", "localhost", false)), bytes -> {
                         var crc = new CRC64();
                         crc.update(bytes, 0, bytes.length);
                         return crc.getValue();
                     }, Md5Utils::md5AsBase64);
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var trust = root.resolve("lance-tensor.jks");
            TestHttpsEndpoint.writeTrustStore(trust, ca.root(), "test-fixture".toCharArray());
            processes.configureOrdinaryOssCompactionTls(ca.root(), trust);
            processes.allowCatalog("dataset_lance", "default");
            processes.allowCatalog("spec_catalog", "default");
            processes.enableOrdinaryWriteReceipts();
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                processes.createSourceCatalog();
                processes.command("CREATE CATALOG dataset_lance WITH ('connector'='lance',"
                        + "'warehouse'='oss://fixture-bucket/lance-tensor','native.storage.oss.endpoint'='"
                        + wire.endpoint() + "','native.storage.oss.region'='cn-hangzhou',"
                        + "'native.storage.oss.path-style-access'='true','native.storage.oss.tls-enabled'='true',"
                        + "'native.storage.oss.access-key'='fixture','native.storage.oss.secret-key'='fixture',"
                        + "'native.storage.oss.sse-type'='AES256')", FLIGHT);
                processes.command("CREATE SCHEMA IF NOT EXISTS dataset_lance.default", FLIGHT);
                processes.command("CREATE TABLE " + SOURCE
                        + " (id BIGINT, tensor VARBINARY, empty_tensor VARBINARY, tensor_shape ARRAY(INTEGER))",
                        FLIGHT);
                var db = processes.metadataDataSource();
                var deployment = new PostgresCatalogDeploymentRepository(db)
                        .getCatalogDescriptor("dataset_lance").orElseThrow().sourceDeclaration().deployment();
                var authority = new JdbcManagedSourceCatalog(db, deployment, ignored -> { throw new AssertionError(); },
                        new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence(),
                        new org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority(),
                        new org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority(
                                new org.pangrova.metadata.security.MetadataTableControlPolicyProjections()));
                var key = new SourceTableKey(ProcessSecurityAuthority.TENANT,
                        new SchemaTableName("default", "reference_source"));
                var emptyPublication = empty ? authority.snapshot(authority.load(key).orElseThrow()) : null;
                if (empty) {
                    assertThat(emptyPublication.table().rows()).isZero();
                }
                processes.command("INSERT INTO " + SOURCE
                        + " VALUES (1, X'000000003f800000c020000040500000', X'', ARRAY[1,4]),"
                        + " (2, CAST(NULL AS VARBINARY), CAST(NULL AS VARBINARY), CAST(NULL AS ARRAY(INTEGER)))",
                        FLIGHT);
                processes.command("INSERT INTO " + SOURCE
                        + " VALUES (3, X'41100000000000004100000040e00000', X'', ARRAY[4,1])", FLIGHT);
                var old = authority.snapshot(authority.load(key).orElseThrow());
                assertThat(old.table().rows()).isEqualTo(3);
                var accepted = old.reference();
                var members = new ArrayList<ExactReceipt>();
                authority.visitAcceptedExactMembers(accepted, members::add);
                var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.OSS,
                        accepted.datasetUri(), wire.endpoint(), "cn-hangzhou",
                        Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                        Map.of("path-style-access", "true", "sse-type", "AES256"));
                var credentials = new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider(
                        "fixture", "fixture");
                LanceOssTensorSdkObservation.Reports reports;
                try (var provider = new OssObjectStoreAccessorProvider(credentials, TestHttpsEndpoint.trustContext(
                        ca.root()))) {
                    reports = LanceOssTensorSdkObservation.observe(authority, accepted, members, location,
                            provider.accessor(location.profile()), root);
                }
                processes.command("INSERT INTO " + SOURCE
                        + " VALUES (4, X'3f8000003f8000003f8000003f800000', X'', ARRAY[2,2])", FLIGHT);
                var current = authority.snapshot(authority.load(key).orElseThrow());
                assertThat(current.reference().version()).isGreaterThan(accepted.version());
                assertThat(current.table().rows()).isEqualTo(4);
                var sql = create(empty ? emptyPublication.reference().version() : accepted.version());
                var refused = processes.executeSql(sql, FLIGHT);
                assertThat(refused.exitCode()).isNotZero();
                assertThat(new IndependentDatasetSnapshotE2ETest.Api(processes)
                        .request("GET", API, null).statusCode()).isBetween(400, 499);

                processes.restartWithOssTensorFixture(accepted, reports.selected(), reports.tensor());
                processes.query(sql, FLIGHT);
                processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION 1", FLIGHT);
                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                var metadata = api.get(API);
                assertThat(metadata.path("state").asText()).isEqualTo("PUBLISHED");
                String manifest = metadata.path("manifestSha256").asText();
                assertThat(manifest).matches("[0-9a-f]{64}");
                var wrong = JsonMapperFactory.shared().valueToTree(Map.of(
                        "manifestSha256", (manifest.startsWith("0") ? "1" : "0").repeat(64)));
                wire.clearRequests();
                assertThat(api.request("POST", API + "/open-snapshot", wrong).statusCode()).isEqualTo(409);
                assertThat(wire.requests()).isEmpty();
                if (empty) {
                    processes.verifyInstalledEmptyTensorClient(manifest, SOURCE,
                            Long.toString(emptyPublication.reference().version()));
                    assertThat(wire.requests()).noneSatisfy(request -> {
                        assertThat(request.method()).isEqualTo("GET");
                        assertThat(request.path()).endsWith(".lance");
                    });
                    verifyEmpty(processes, api, wire, db, manifest);
                    return;
                }
                processes.verifyInstalledFixedTensorClient(manifest, SOURCE, Long.toString(accepted.version()));
                verifySelectedRoster(db, manifest);
                // Explicit cancellation after opening the original result must drain only its own lease.
                var opened = api.json("POST", API + "/open-snapshot",
                        JsonMapperFactory.shared().valueToTree(Map.of("manifestSha256", manifest)));
                String readId = opened.path("readId").asText();
                var endpoint = JsonMapperFactory.shared().treeToValue(opened.path("resultEndpoint"),
                        org.pangrova.common.client.result.ResultEndpoint.class);
                assertThat(endpoint.protocol()).isEqualTo(FLIGHT.value());
                try (var client = processes.coordinatorClientBuilder().build();
                     var stream = client.openResult(endpoint, opened.path("admissionDeadlineEpochMs").asLong())) {
                    assertThat(stream.next()).isTrue();
                }
                assertThat(api.request("DELETE", "/v1/training-datasets/reads/" + readId, null).statusCode())
                        .isEqualTo(204);
                org.awaitility.Awaitility.await("original tensor read drains").atMost(Duration.ofSeconds(60))
                        .untilAsserted(() -> verifyReadDrained(db, readId));
                var nativeReads = wire.requests().stream()
                        .filter(request -> "NATIVE_OSS_PRESIGNED".equals(request.authorization())
                                && "GET".equals(request.method()) && request.path().endsWith(".lance")).toList();
                assertThat(nativeReads).isNotEmpty().allSatisfy(request ->
                        assertThat(members).anySatisfy(member -> {
                            assertThat(request.path()).endsWith("/" + member.revision().objectKey());
                            assertThat(request.query()).isEqualTo("versionId=" + member.revision().versionId());
                        }));
                processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 1", FLIGHT);
                wire.clearRequests();
                var original = JsonMapperFactory.shared().valueToTree(Map.of("manifestSha256", manifest));
                assertThat(api.request("POST", API + "/open-snapshot", original).statusCode()).isEqualTo(409);
                assertThat(wire.requests()).isEmpty();
                assertThat(members).allSatisfy(member ->
                        assertThat(wire.historicalObject("/fixture-bucket/" + member.revision().objectKey(),
                                member.revision().versionId())).isPresent());
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Original OSS tensor diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyEmpty(IndependentLocalProcesses processes,
            IndependentDatasetSnapshotE2ETest.Api api, OssVersionedObjectFixture wire, javax.sql.DataSource db,
            String manifest) throws Exception {
        var original = JsonMapperFactory.shared().valueToTree(Map.of("manifestSha256", manifest));
        wire.clearRequests();
        var opened = api.json("POST", API + "/open-snapshot", original);
        String readId = opened.path("readId").asText();
        var endpoint = JsonMapperFactory.shared().treeToValue(opened.path("resultEndpoint"),
                org.pangrova.common.client.result.ResultEndpoint.class);
        assertThat(endpoint.protocol()).isEqualTo(FLIGHT.value());
        // Enrollment may GET the accepted version's manifest to prove it is empty; no data
        // object read is permitted before the public direct result has been acknowledged.
        assertThat(wire.requests()).noneSatisfy(request -> {
            assertThat(request.method()).isEqualTo("GET");
            assertThat(request.path()).endsWith(".lance");
        });
        wire.clearRequests();
        try (var client = processes.coordinatorClientBuilder().build();
             var stream = client.openResult(endpoint, opened.path("admissionDeadlineEpochMs").asLong())) {
            assertThat(stream.columns()).extracting(column -> column.name())
                    .containsExactly("id", "tensor", "empty_tensor", "variable_tensor", "tensor_shape");
            assertThat(stream.columns()).extracting(column -> column.sqlType())
                    .containsExactly(java.sql.Types.BIGINT, java.sql.Types.VARBINARY, java.sql.Types.VARBINARY,
                            java.sql.Types.VARBINARY, java.sql.Types.ARRAY);
            assertThat(stream.next()).isFalse();
        }
        org.awaitility.Awaitility.await("empty tensor Flight FINISHED").atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(processes.status(readId).state()).isEqualTo("FINISHED"));
        assertThat(wire.requests()).isEmpty();
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT member_count FROM dataset_physical_split_manifests
                WHERE catalog_name='spec_catalog' AND schema_name='default'
                  AND dataset_name='reference_dataset' AND version=1 AND logical_manifest_sha256=?
                """)) {
            statement.setString(1, manifest);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).isZero();
                assertThat(rows.next()).isFalse();
            }
        }
        assertThat(api.request("DELETE", "/v1/training-datasets/reads/" + readId, null).statusCode())
                .isEqualTo(204);
        org.awaitility.Awaitility.await("empty tensor read drains").atMost(Duration.ofSeconds(60))
                .untilAsserted(() -> {
                    try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                            "SELECT state FROM training_dataset_read_leases WHERE read_id=?")) {
                        statement.setString(1, readId);
                        try (var rows = statement.executeQuery()) {
                            assertThat(rows.next()).isTrue();
                            assertThat(rows.getString(1)).isEqualTo("DRAINED");
                        }
                    }
                });
        processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 1", FLIGHT);
        wire.clearRequests();
        assertThat(api.request("POST", API + "/open-snapshot", original).statusCode()).isEqualTo(409);
        assertThat(wire.requests()).isEmpty();
    }

    private static void verifySelectedRoster(javax.sql.DataSource db, String manifest) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT member_count FROM dataset_physical_split_manifests
                WHERE catalog_name='spec_catalog' AND schema_name='default'
                  AND dataset_name='reference_dataset' AND version=1 AND logical_manifest_sha256=?
                """)) {
            statement.setString(1, manifest);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).isGreaterThanOrEqualTo(2).isLessThanOrEqualTo(128);
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static void verifyReadDrained(javax.sql.DataSource db, String readId) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "SELECT state FROM training_dataset_read_leases WHERE read_id=?")) {
            statement.setString(1, readId);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("DRAINED");
            }
        }
    }

    private static String create(long version) throws Exception {
        var definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", Map.of(SOURCE, Long.toString(version)),
                "source_query", "SELECT id, tensor, empty_tensor, tensor AS variable_tensor, tensor_shape FROM "
                        + SOURCE,
                "schema", Map.of("id", "BIGINT", "tensor", "VARBINARY", "empty_tensor", "VARBINARY",
                        "variable_tensor", "VARBINARY", "tensor_shape", "ARRAY(INTEGER)"),
                "lineage", List.of(SOURCE), "retention_until_epoch_ms",
                Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli(), "read_strategy", "SNAPSHOT",
                "variable_tensor_columns", Map.of("variable_tensor",
                        Map.of("shape_column", "tensor_shape", "dtype", "float32",
                                "axes", List.of("height", "width"), "byte_order", "big", "unit", "mm")),
                "tensor_columns", Map.of(
                        "tensor", Map.of("dtype", "float32", "shape", List.of(2, 2),
                                "axes", List.of("height", "width"), "byte_order", "big", "unit", "mm"),
                        "empty_tensor", Map.of("dtype", "uint8", "shape", List.of(0),
                                "axes", List.of("points"), "byte_order", "little", "unit", "1"))));
        return "CREATE TRAINING DATASET " + DATASET + " VERSION 1 AS '" + definition.replace("'", "''") + "'";
    }
}
