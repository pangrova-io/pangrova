package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.client.jdbc.PangrovaStatement;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Verifies committed-row checks, persisted measurements and blocked publication using independent SDK reads. */
@E2ETest
class IndependentQualityFormatsE2ETest extends ContainerTestBase {
    @TempDir
    Path oracle;

    private static final String TABLE = "spec_catalog.default.quality_scores";
    private static final String CREATE = "CREATE TABLE " + TABLE + " (id BIGINT, score BIGINT, payload BIGINT)";
    private static final Map<Long, Long> SCORES = Map.of(1L, 15L, 2L, -10L);

    @ParameterizedTest
    @ValueSource(strings = {"paimon", "lance"})
    void qualityRulesReadTheRealFormatAndVetoPublication(String format) throws Exception {
        if ("lance".equals(format)) {
            // Native managed Lance is a versioned provider contract; never recover its head through internal PG.
            try (var objects = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
                    var processes = new IndependentLocalProcesses()) {
                var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(objects);
                processes.allowCatalog("spec_catalog", "default");
                processes.enableOrdinaryWriteReceipts();
                try {
                    processes.startCoordinatorAndFirstWorker();
                    processes.startSecondWorker();
                    processes.enrollOrdinaryWorkers();
                    processes.command("CREATE CATALOG spec_catalog WITH ('connector'='lance',"
                            + "'warehouse'='s3://fixture-bucket/warehouse',"
                            + "'native.storage.s3.endpoint'='" + endpoint + "','native.storage.s3.region'='us-east-1',"
                            + "'native.storage.s3.path-style-access'='true','native.storage.s3.tls-enabled'='false',"
                            + "'native.storage.s3.access-key'='minioadmin','native.storage.s3.secret-key'='minioadmin')",
                            ResultProtocol.GRPC_TLS);
                    processes.command("CREATE SCHEMA IF NOT EXISTS spec_catalog.default", ResultProtocol.GRPC_TLS);
                    verifyQuality(processes, format, endpoint);
                } catch (Exception | Error failure) {
                    failure.addSuppressed(new IllegalStateException("Quality diagnostics: " + processes.retainDiagnostics()));
                    throw failure;
                }
            }
            return;
        }
        // A managed Paimon declaration must use the real original signed schema and native versioned objects.
        try (var objects = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
                var processes = new IndependentLocalProcesses()) {
            try {
                var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(objects);
                processes.allowCatalog("spec_catalog", "default", "db");
                processes.provisionPaimonFirstRead(PaimonQualificationCatalog.minio("spec_catalog", "warehouse", endpoint), CREATE);
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.verifyProvisionedPaimon();
                var reports = Files.createDirectory(oracle.resolve("paimon-enrollment"));
                processes.enrollPaimonCompaction("spec_catalog",
                        IndependentPaimonCompactionE2ETest.unqualifiedCreate(processes, reports, "spec_catalog"));
                verifyQuality(processes, format, endpoint);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Quality diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private void verifyQuality(IndependentLocalProcesses processes, String format, URI endpoint) throws Exception {
        processes.command(CREATE, ResultProtocol.GRPC_TLS);
        var seed = processes.command("INSERT INTO " + TABLE + " VALUES (1, 15, 100), (2, -10, 100)",
                ResultProtocol.GRPC_TLS);
        long ruleId;
        UUID tableId;
        String manual;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            try (var rule = sql.executeQuery("CREATE DATA QUALITY RULE positive ON " + TABLE
                    + " CHECK (score > 0) SEVERITY ERROR")) {
                assertThat(rule.next()).isTrue();
                ruleId = rule.getLong("rule_id");
                tableId = UUID.fromString(rule.getString("table_id"));
            }
            try (var rows = sql.executeQuery("RUN DATA QUALITY CHECK ON " + TABLE)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong("rule_id")).isEqualTo(ruleId);
                assertThat(rows.getLong("total_rows")).isEqualTo(2);
                assertThat(rows.getLong("failed_rows")).isOne();
                assertThat(rows.getBoolean("passed")).isFalse();
                assertThat(rows.next()).isFalse();
            }
            manual = sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow().queryId();
            assertThatThrownBy(() -> sql.execute("INSERT INTO " + TABLE + " VALUES (3, 20, 100)"))
                    .isInstanceOf(SQLException.class).hasMessageContaining("GOVERNANCE-0002")
                    .hasMessageContaining("Write blocked by quality rules").hasMessageNotContaining("positive");
            var rejected = sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow().queryId();
            assertThat(rejected).isNotEqualTo(manual);
            var measured = ProcessQualityMeasurements.read(processes, rejected, TABLE, tableId, ruleId);
            assertThat(measured.ruleId()).isEqualTo(ruleId);
            assertThat(measured.committedRevision()).isPositive();
            assertThat(measured.totalRows()).isEqualTo(2);
            assertThat(measured.failedRows()).isOne();
            assertThat(measured.passed()).isFalse();
        }
        var snapshot = format.equals("paimon") ? paimon(processes, seed.queryId(), tableId) : lance(processes, endpoint, seed.queryId(), tableId);
        LoggerFactory.getLogger(IndependentQualityFormatsE2ETest.class).info(
                "event=quality_format_verified format={} seed={} manual={} tableId={} ruleId={} snapshot={} sha256={}",
                format, seed.queryId(), manual, tableId, ruleId, snapshot.version(), snapshot.digest());
    }

    private record Snapshot(long version, String digest) {}

    private static Snapshot paimon(IndependentLocalProcesses processes, String seedQuery, UUID tableId) throws Exception {
        var catalog = processes.paimon("spec_catalog");
        var key = new org.pangrova.connector.api.metadata.SourceTableKey(ProcessSecurityAuthority.TENANT,
                new org.pangrova.connector.api.metadata.table.SchemaTableName("default", "quality_scores"));
        var selected = catalog.select(key, java.util.OptionalLong.empty()).orElseThrow().publication();
        var receipt = processes.stageAuthority().originalWriteReceipt(seedQuery).orElseThrow();
        assertThat(receipt.sourceKind()).isEqualTo(org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_PUBLICATION);
        assertThat(selected.root().tableUuid()).isEqualTo(tableId).isEqualTo(receipt.table());
        assertThat(receipt.fingerprint()).isEqualTo(selected.fingerprint());
        assertThat(selected.snapshot()).isPositive();
        var original = catalog.original(selected);
        assertThat(catalog.snapshot(selected).id()).isEqualTo(selected.snapshot());
        var scores = new HashMap<Long, Long>();
        // The official SDK uses only original immutable object versions, not a live catalog pointer.
        for (var row : catalog.rows(selected)) {
            assertThat(row.getLong("payload")).isEqualTo(100L);
            assertThat(scores.put(row.getLong("id"), row.getLong("score"))).isNull();
        }
        assertThat(scores).isEqualTo(SCORES);
        assertThat(catalog.original(selected)).isEqualTo(original);
        assertThat(catalog.select(key, java.util.OptionalLong.empty()).orElseThrow().publication()).isEqualTo(selected);
        var digest = Sha256Digests.sha256Hex(original.request().original().requestWire());
        assertThat(digest).isEqualTo(selected.requestSha256());
        return new Snapshot(selected.snapshot(), digest);
    }

    private Snapshot lance(IndependentLocalProcesses processes, URI endpoint, String seedQuery, UUID tableId)
            throws Exception {
        var original = processes.lance("spec_catalog", "default", "quality_scores");
        var accepted = original.reference();
        var receipt = processes.stageAuthority().originalWriteReceipt(seedQuery).orElseThrow();
        assertThat(original.table()).isEqualTo(tableId).isEqualTo(receipt.table());
        assertThat(original.rows()).isEqualTo(SCORES.size());
        assertThat(receipt.fingerprint()).isEqualTo(accepted.membershipId());
        assertThat(accepted.version()).isPositive();
        var credentials = software.amazon.awssdk.auth.credentials.StaticCredentialsProvider.create(
                software.amazon.awssdk.auth.credentials.AwsBasicCredentials.create("minioadmin", "minioadmin"));
        try (var client = software.amazon.awssdk.services.s3.S3Client.builder().endpointOverride(endpoint)
                .forcePathStyle(true).region(software.amazon.awssdk.regions.Region.US_EAST_1)
                .credentialsProvider(credentials).build()) {
            var manifest = readExact(client, original.manifest(), accepted.datasetUri());
            String digest = Sha256Digests.sha256Hex(manifest);
            assertThat(digest).isEqualTo(original.manifest().sha256())
                    .isEqualTo(java.util.HexFormat.of().formatHex(accepted.manifestSha256()));
            // Only the exact original accepted manifest and exact native member versions are copied.
            Path lookup = oracle.resolve(PublishedLanceSchemaOracle.sdkManifestPath(accepted.version()));
            Files.createDirectories(lookup.getParent());
            Files.write(lookup, manifest, java.nio.file.StandardOpenOption.CREATE_NEW);
            var seen = new java.util.HashSet<String>();
            for (var member : original.members()) {
                String relative = member.uri().substring(accepted.datasetUri().length() + 1);
                org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.requireRelativePath(relative);
                if (!seen.add(relative)) throw new IllegalStateException("Repeated original source object");
                var destination = oracle.resolve(relative).normalize();
                assertThat(destination).startsWith(oracle.toAbsolutePath().normalize());
                Files.createDirectories(destination.getParent());
                Files.write(destination, readExact(client, member, accepted.datasetUri()),
                        java.nio.file.StandardOpenOption.CREATE_NEW);
            }
            assertThat(seen).isNotEmpty();
            LanceBtreeRowsOracle.read(oracle, accepted.version(), SCORES);
            return new Snapshot(accepted.version(), digest);
        }
    }

    private static byte[] readExact(software.amazon.awssdk.services.s3.S3Client client,
            org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt receipt, String originalRoot)
            throws java.io.IOException {
        var revision = receipt.revision();
        URI source = URI.create(receipt.uri());
        assertThat(receipt.uri()).startsWith(originalRoot + "/");
        assertThat(source.getScheme()).isEqualTo("s3");
        assertThat(source.getHost()).isEqualTo("fixture-bucket");
        assertThat(revision.objectKey()).isEqualTo(source.getRawPath().substring(1));
        if (revision.sizeBytes() <= 0 || revision.sizeBytes() > 16L * 1024 * 1024
                || revision.versionId().isBlank()) throw new IllegalStateException("Unbounded original quality object");
        try (var reply = client.getObject(software.amazon.awssdk.services.s3.model.GetObjectRequest.builder()
                .bucket(source.getHost()).key(revision.objectKey()).versionId(revision.versionId()).build())) {
            assertThat(reply.response().versionId()).isEqualTo(revision.versionId());
            byte[] bytes = reply.readNBytes(Math.toIntExact(revision.sizeBytes() + 1));
            assertThat(bytes.length).isEqualTo(revision.sizeBytes());
            assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(receipt.sha256());
            return bytes;
        }
    }
}
