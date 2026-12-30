package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.aliyun.sdk.service.oss2.utils.Md5Utils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

/** Independent OSS-linked role qualification; a signed versioned wire fixture is not a cloud account. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentOssTensorDatasetE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String DATASET = "spec_catalog.default.reference_dataset";
    private static final String API = "/v1/training-datasets/spec_catalog/default/reference_dataset/versions/1";
    private static final String COLUMNS =
            " (id BIGINT, tensor VARBINARY, empty_tensor VARBINARY, tensor_shape ARRAY(INTEGER))";

    @Test
    void icebergOssOriginalTensorSnapshotSurvivesAppendAndRetirement(@TempDir Path root) throws Exception {
        qualify(root, false);
    }

    @Test
    void paimonOssOriginalAppendTensorSnapshotSurvivesAppendAndRetirement(@TempDir Path root) throws Exception {
        qualify(root, true);
    }

    private static void qualify(Path root, boolean paimon) throws Exception {
        String catalog = paimon ? "lake" : "spec_catalog";
        String format = paimon ? "PAIMON" : "ICEBERG";
        String source = paimon ? "lake.db.docs" : "spec_catalog.default.reference_source";
        String warehouse = "oss://fixture-bucket/tensor-" + format.toLowerCase(java.util.Locale.ROOT);
        try (var ca = new TestTlsAuthority(root);
             var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                     ca.root(), ca.issue("tensor-oss", "localhost", false)),
                     IndependentOssTensorDatasetE2ETest::crc64, Md5Utils::md5AsBase64);
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var trust = root.resolve("tensor-oss.jks");
            TestHttpsEndpoint.writeTrustStore(trust, ca.root(), "test-fixture".toCharArray());
            processes.configureOrdinaryOssCompactionTls(ca.root(), trust);
            processes.allowCatalog(catalog, paimon ? "db" : "default");
            processes.allowCatalog("spec_catalog", "default");
            processes.enableOrdinaryWriteReceipts();
            try {
                processes.startCoordinatorAndFirstWorker();
                if (paimon) {
                    declareCatalog(processes, "spec_catalog", false, "oss://fixture-bucket/tensor-target", wire.endpoint());
                    IndependentManagedIcebergOssE2ETest.requireEmptyNamespace(processes, "spec_catalog", "default");
                }
                declareCatalog(processes, catalog, paimon, warehouse, wire.endpoint());
                var key = new SourceTableKey(ProcessSecurityAuthority.TENANT,
                        new SchemaTableName(paimon ? "db" : "default", paimon ? "docs" : "reference_source"));
                var declared = paimon ? null : processes.sourceDeclaration(catalog);
                var authority = processes.stageAuthority();
                if (paimon) {
                    var report = IndependentPaimonCompactionE2ETest.unqualifiedCreate(processes, root, catalog);
                    assertThat(wire.currentObjects()).isEmpty();
                    processes.enrollPaimonCompaction(catalog, report);
                } else {
                    IndependentManagedIcebergOssE2ETest.requireEmptyNamespace(processes, catalog, "default");
                    assertThat(wire.currentObjects()).isEmpty();
                    var report = Files.writeString(root.resolve("iceberg-oss-empty.txt"),
                            declared.deployment() + " warehouse=" + warehouse
                                    + " namespace=default tables=0 objects=0");
                    processes.enrollIcebergWrites(catalog, report);
                }
                var paimonHeads = paimon ? processes.paimon(catalog) : null;
                processes.command("CREATE TABLE " + source + COLUMNS + (paimon
                        ? " WITH ('file.format'='parquet','bucket'='2','bucket-key'='id','write-only'='true')"
                        : " WITH ('format-version'='2')"), FLIGHT);
                processes.command("INSERT INTO " + source
                        + " VALUES (1, X'000000003f800000c020000040500000', X'', ARRAY[1,4]),"
                        + " (2, CAST(NULL AS VARBINARY), CAST(NULL AS VARBINARY), CAST(NULL AS ARRAY(INTEGER))),"
                        + " (3, X'41100000000000004100000040e00000', X'', ARRAY[4,1])", FLIGHT);
                long version;
                List<Original> originalsFromMeta;
                java.util.UUID originalTable;
                if (paimon) {
                    var old = paimonHeads.select(key, OptionalLong.empty()).orElseThrow().publication();
                    assertThat(old.root().scope().tableRoot()).startsWith(warehouse + "/");
                    version = old.snapshot();
                    originalTable = old.root().tableUuid();
                    originalsFromMeta = paimonHeads.original(old).members().stream()
                            .filter(member -> member.uri().endsWith(".parquet"))
                            .map(member -> original(member.uri(), member.version(), member.bytes(), member.sha256())).toList();
                } else {
                    var old = authority.meta().iceberg(authority.coordinator(), catalog, "default", "reference_source");
                    assertThat(old.deployment()).isEqualTo(declared.deployment());
                    assertThat(old.root()).startsWith(warehouse + "/");
                    version = old.snapshot();
                    originalTable = old.table();
                    originalsFromMeta = old.members().stream().filter(member -> member.uri().endsWith(".parquet"))
                            .map(member -> original(member.uri(), member.revision().versionId(),
                                    member.revision().sizeBytes(), member.sha256())).toList();
                }
                assertThat(version).isPositive();
                assertThat(originalsFromMeta).isNotEmpty().doesNotHaveDuplicates();
                var originals = originalsFromMeta.stream()
                        .map(item -> new OssVersionedObjectFixture.CurrentObject(item.path(), item.version(), item.bytes()))
                        .toList();
                assertThat(wire.currentObjects()).containsAll(originals);
                for (var item : originalsFromMeta) {
                    assertThat(wire.historicalObject(item.path(), item.version()))
                            .contains(new OssVersionedObjectFixture.StoredObject(item.bytes(), item.sha256()));
                }
                assertThat(originals).isNotEmpty().allSatisfy(object -> {
                    assertThat(object.path()).startsWith(warehouse.replace("oss://", "/") + "/");
                    assertThat(object.version()).startsWith("v");
                    assertThat(wire.historicalObject(object.path(), object.version())).isPresent();
                });
                processes.command("INSERT INTO " + source
                        + " VALUES (4, X'3f8000003f8000003f8000003f800000', X'', ARRAY[2,2])", FLIGHT);
                long latest;
                if (paimon) {
                    var current = paimonHeads.select(key, OptionalLong.empty()).orElseThrow().publication();
                    assertThat(current.root().tableUuid()).isEqualTo(originalTable);
                    latest = current.snapshot();
                } else {
                    var current = authority.meta().iceberg(authority.coordinator(), catalog, "default", "reference_source");
                    assertThat(current.deployment()).isEqualTo(declared.deployment());
                    assertThat(current.table()).isEqualTo(originalTable);
                    latest = current.snapshot();
                }
                assertThat(latest).isNotEqualTo(version);
                try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                        var rows = statement.executeQuery("SELECT COUNT(*) FROM " + source)) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isEqualTo(4);
                    assertThat(rows.next()).isFalse();
                }
                publishAndVerify(processes, source, format, version, wire, originals);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("OSS tensor diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private record Original(String path, String version, int bytes, String sha256) {}

    private static Original original(String uri, String version, long bytes, String sha256) {
        var object = java.net.URI.create(uri);
        assertThat(object.getScheme()).isEqualTo("oss");
        assertThat(object.getHost()).isEqualTo("fixture-bucket");
        return new Original("/" + object.getHost() + object.getRawPath(), version, Math.toIntExact(bytes), sha256);
    }

    private static void declareCatalog(IndependentLocalProcesses processes, String catalog, boolean paimon,
            String warehouse, String endpoint) throws Exception {
        if (paimon) {
            processes.declarePaimonFixture(PaimonQualificationCatalog.oss(catalog, warehouse, endpoint, false));
            return;
        }
        String configuration = "'connector'='iceberg','type'='meta',";
        processes.command("CREATE CATALOG " + catalog + " WITH (" + configuration
                + "'warehouse'='" + warehouse + "','native.storage.oss.endpoint'='" + endpoint + "',"
                + "'native.storage.oss.region'='cn-hangzhou','native.storage.oss.path-style-access'='true',"
                + "'native.storage.oss.tls-enabled'='true','native.storage.oss.sse-type'='AES256',"
                + "'native.storage.oss.access-key'='${ENV:PANGROVA_TEST_ORDINARY_OSS_ACCESS}',"
                + "'native.storage.oss.secret-key'='${ENV:PANGROVA_TEST_ORDINARY_OSS_SECRET}')", FLIGHT);
    }

    private static void publishAndVerify(IndependentLocalProcesses processes, String source, String format,
            long version, OssVersionedObjectFixture wire, List<OssVersionedObjectFixture.CurrentObject> originals)
            throws Exception {
        var definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", Map.of(source, Long.toString(version)),
                "source_query", "SELECT id, tensor, empty_tensor, tensor AS variable_tensor, tensor_shape FROM "
                        + source,
                "schema", Map.of("id", "BIGINT", "tensor", "VARBINARY", "empty_tensor", "VARBINARY",
                        "variable_tensor", "VARBINARY", "tensor_shape", "ARRAY(INTEGER)"),
                "lineage", List.of(source), "retention_until_epoch_ms",
                Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli(), "read_strategy", "SNAPSHOT",
                "variable_tensor_columns", Map.of("variable_tensor",
                        Map.of("shape_column", "tensor_shape", "dtype", "float32",
                                "axes", List.of("height", "width"), "byte_order", "big", "unit", "mm")),
                "tensor_columns", Map.of(
                        "tensor", Map.of("dtype", "float32", "shape", List.of(2, 2),
                                "axes", List.of("height", "width"), "byte_order", "big", "unit", "mm"),
                        "empty_tensor", Map.of("dtype", "uint8", "shape", List.of(0),
                                "axes", List.of("points"), "byte_order", "little", "unit", "1"))));
        processes.query("CREATE TRAINING DATASET " + DATASET + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION 1", FLIGHT);
        var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
        var metadata = api.get(API);
        assertThat(metadata.path("state").asText()).isEqualTo("PUBLISHED");
        String manifest = metadata.path("manifestSha256").asText();
        assertThat(manifest).matches("[0-9a-f]{64}");
        assertThat(metadata.path("sourceVersions").size()).isOne();
        assertThat(metadata.path("sourceVersions").get(0).path("format").asText()).isEqualTo(format);
        assertThat(metadata.path("sourceVersions").get(0).path("snapshot").asText())
                .isEqualTo(Long.toString(version));
        var incorrect = JsonMapperFactory.shared().valueToTree(Map.of(
                "manifestSha256", (manifest.startsWith("0") ? "1" : "0").repeat(64)));
        wire.clearRequests();
        assertThat(api.request("POST", API + "/open-snapshot", incorrect).statusCode()).isEqualTo(409);
        assertThat(wire.requests()).isEmpty();
        processes.verifyInstalledFixedTensorClient(manifest, source, Long.toString(version));
        var reads = wire.requests().stream().filter(request -> "GET".equals(request.method())
                && request.path().endsWith(".parquet")).toList();
        assertThat(reads).isNotEmpty().allSatisfy(request -> {
            assertThat(request.bytes()).isPositive();
            assertThat(originals).anySatisfy(object -> {
                assertThat(request.path()).isEqualTo(object.path());
                assertThat(request.query()).isEqualTo("versionId=" + object.version());
            });
        }).anySatisfy(request -> assertThat(request.authorization()).isEqualTo("NATIVE_OSS_PRESIGNED"));
        processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 1", FLIGHT);
        var original = JsonMapperFactory.shared().valueToTree(Map.of("manifestSha256", manifest));
        wire.clearRequests();
        assertThat(api.request("POST", API + "/open-snapshot", original).statusCode()).isEqualTo(409);
        assertThat(wire.requests()).isEmpty();
        assertThat(originals).allSatisfy(object ->
                assertThat(wire.historicalObject(object.path(), object.version())).isPresent());
    }

    private static long crc64(byte[] bytes) {
        var crc = new CRC64();
        crc.update(bytes, 0, bytes.length);
        return crc.getValue();
    }
}
