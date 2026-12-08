package org.pangrova.testing.integration.e2e.speculation;

import com.fasterxml.jackson.databind.JsonNode;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.testing.integration.catalog.PaimonIssuedWorkerIntegrationTest;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.MinioContainer;
import org.pangrova.worker.function.NativeFunctionConfig;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Public Paimon Dataset ownership and historical Flight rows from separately packaged roles. */
@E2ETest
class IndependentPaimonDatasetSnapshotE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String DATASET = "spec_catalog.default.paimon_dataset";
    private static final String VERSIONS = "/v1/training-datasets/spec_catalog/default/paimon_dataset/versions/";
    private static final String API = VERSIONS + "1";
    private static final String SOURCE = "lake.db.docs";
    private static final String ICEBERG_SOURCE = "spec_catalog.default.paimon_dataset_labels";
    // The real idle retention poll runs every 60s. Allow one whole poll plus 30s
    // of scheduling/metadata slack, and reserve a further 30s for observing the
    // first retirement while the second version is guaranteed not to have expired.
    private static final Duration RETIREMENT_POLL_TOLERANCE = Duration.ofSeconds(90);
    private static final Duration SURVIVING_OWNER_OBSERVATION = Duration.ofSeconds(30);

    @TempDir Path drafts;

    @Test
    void publishedDatasetHoldsExactOriginalRowsUntilRetirementAndRechecksSourceAccess() throws Exception {
        verifyHistoricalDataset(false);
    }

    @Test
    void mixedPaimonAndIcebergDatasetReadsBothHistoricalSnapshotsAndRetiresBothOwners() throws Exception {
        verifyHistoricalDataset(true);
    }

    private void verifyHistoricalDataset(boolean mixed) throws Exception {
        try (var minio = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            minio.start();
            var endpoint = URI.create("http://" + minio.getHost() + ":" + minio.getMappedPort(9000));
            try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create("minioadmin", "minioadmin"))).build()) {
                objects.createBucket(r -> r.bucket("fixture-bucket"));
                objects.putBucketVersioning(r -> r.bucket("fixture-bucket").versioningConfiguration(v ->
                        v.status(BucketVersioningStatus.ENABLED)));
            }
            try {
                processes.allowCatalog("lake", "db");
                if (!mixed) processes.enablePhysicalDatasetQualification();
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                processes.command("CREATE CATALOG lake WITH ('connector'='paimon','metastore'='pangrova',"
                        + "'warehouse'='s3://fixture-bucket/warehouse','native.storage.s3.endpoint'='" + endpoint + "',"
                        + "'native.storage.s3.region'='us-east-1','native.storage.s3.path-style-access'='true',"
                        + "'native.storage.s3.tls-enabled'='false','native.storage.s3.access-key'='minioadmin',"
                        + "'native.storage.s3.secret-key'='minioadmin')", FLIGHT);
                if (mixed) processes.startSecondWorker();
                var db = processes.metadataDataSource();
                var deployed = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake").orElseThrow();
                var catalog = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", deployed.incarnationId(),
                        deployed.revision()), "paimon", deployed.properties(), deployed.allowedTenants());
                var publications = PaimonIssuedWorkerIntegrationTest.publishForSql(db, catalog,
                        ProcessSecurityAuthority.TENANT, drafts);
                var old = publications.get(0);
                var current = publications.get(1);
                var expected = old.sdkRows(db);
                assertThat(expected).containsExactly(7L);
                assertThat(current.sdkRows(db)).containsExactly(7L, 9L);
                String snapshot = Long.toString(old.publication().snapshot());
                String icebergSnapshot = null;
                if (mixed) {
                    processes.command("CREATE TABLE " + ICEBERG_SOURCE + " (id BIGINT)", FLIGHT);
                    processes.command("INSERT INTO " + ICEBERG_SOURCE + " VALUES (7), (9)", FLIGHT);
                    icebergSnapshot = Long.toString(scalar(processes, "SELECT snapshot_id FROM "
                            + ICEBERG_SOURCE + "$refs WHERE name='main'"));
                }
                var retention = Instant.now().plus(Duration.ofMinutes(3));
                publish(processes, 1, snapshot, icebergSnapshot, retention);
                if (mixed) {
                    // A latest Iceberg scan would duplicate the historical Paimon row. A latest
                    // Paimon scan would include row 9. The retained join must do neither.
                    processes.command("INSERT INTO " + ICEBERG_SOURCE + " VALUES (7)", FLIGHT);
                    assertThat(activeIcebergOwners(processes, icebergSnapshot)).isOne();
                }
                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                var metadata = api.get(API);
                requireSnapshotMetadata(metadata, snapshot, icebergSnapshot);
                assertThat(activeOwners(db, old.publication().fingerprint())).isOne();
                // Establish both independent owners before the bounded Native query/drain round.
                var firstRetirementDeadline = retention.plus(RETIREMENT_POLL_TOLERANCE);
                var secondRetention = firstRetirementDeadline.plus(SURVIVING_OWNER_OBSERVATION);
                publish(processes, 2, snapshot, icebergSnapshot, secondRetention);
                assertThat(activeOwners(db, old.publication().fingerprint())).isEqualTo(2);
                if (mixed) assertThat(activeIcebergOwners(processes, icebergSnapshot)).isEqualTo(2);
                var request = JsonMapperFactory.shared().valueToTree(Map.of(
                        "manifestSha256", metadata.path("manifestSha256").asText()));
                readAndDrain(processes, api, db, request, expected);
                if (!mixed) verifyPhysicalPages(processes, api, request.path("manifestSha256").asText(), expected);
                assertThat(activeOwners(db, old.publication().fingerprint())).isEqualTo(2);
                var grants = new JdbcGrantStore(db);
                assertThat(grants.revokeGrants("spec_process_operator", Privilege.ALL, "lake", "*", "*")).isOne();
                var denied = api.request("POST", API + "/open-snapshot", request);
                assertThat(denied.statusCode()).as(denied.body()).isEqualTo(403);
                assertThat(activeOwners(db, old.publication().fingerprint())).isEqualTo(2);
                grants.addGrant(PrivilegeGrant.of("spec_process_operator", Privilege.ALL, "CATALOG",
                        "lake", "*", "*", null));
                processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 1", FLIGHT);
                await("release only the retired Paimon Dataset owner").pollDelay(Duration.ZERO)
                        .pollInterval(Duration.ofSeconds(2)).atMost(remainingUntil(firstRetirementDeadline))
                        .untilAsserted(() ->
                                assertThat(api.get(API).path("state").asText()).isEqualTo("RETIRED"));
                assertThat(Instant.now()).isAfterOrEqualTo(retention).isBefore(secondRetention);
                assertThat(activeOwners(db, old.publication().fingerprint())).isOne();
                if (mixed) assertThat(activeIcebergOwners(processes, icebergSnapshot)).isOne();
                var secondApi = VERSIONS + "2";
                var secondMetadata = api.get(secondApi);
                requireSnapshotMetadata(secondMetadata, snapshot, icebergSnapshot);
                assertThat(secondMetadata.path("manifestSha256")).isNotEqualTo(metadata.path("manifestSha256"));
                assertThat(Instant.now()).isBefore(secondRetention);
                processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 2", FLIGHT);
                await("release the second Paimon Dataset owner").pollDelay(Duration.ZERO)
                        .pollInterval(Duration.ofSeconds(2))
                        .atMost(remainingUntil(secondRetention.plus(RETIREMENT_POLL_TOLERANCE)))
                        .untilAsserted(() ->
                                assertThat(api.get(secondApi).path("state").asText()).isEqualTo("RETIRED"));
                assertThat(Instant.now()).isAfterOrEqualTo(secondRetention);
                assertThat(activeOwners(db, old.publication().fingerprint())).isZero();
                if (mixed) assertThat(activeIcebergOwners(processes, icebergSnapshot)).isZero();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Dataset process diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    /** The private cursor must read the original SDK-published row after a later append. */
    private static void verifyPhysicalPages(IndependentLocalProcesses processes,
            IndependentDatasetSnapshotE2ETest.Api api, String manifest, List<Long> expected) throws Exception {
        String memberPath = API + "/qualification/physical-member";
        String pagePath = API + "/qualification/physical-page";
        var first = IndependentPhysicalDatasetE2ETest.discover(api, memberPath, manifest, null);
        assertThat(first.confirmedPosition()).isEqualTo(-1);
        var confirmed = new ArrayList<Long>();
        var checkpoint = IndependentPhysicalDatasetE2ETest.readAndConfirm(
                processes, api, pagePath, manifest, first, 1, confirmed);
        assertThat(checkpoint.confirmedPosition()).isZero();
        assertThat(checkpoint.exhausted()).isFalse();
        assertThat(confirmed).containsExactlyElementsOf(expected);
        var replay = new ArrayList<Long>();
        assertThat(IndependentPhysicalDatasetE2ETest.readAndConfirm(
                processes, api, pagePath, manifest, first, 1, replay)).isEqualTo(checkpoint);
        assertThat(replay).containsExactlyElementsOf(expected);
        var end = IndependentPhysicalDatasetE2ETest.readAndConfirm(
                processes, api, pagePath, manifest, checkpoint, 1, confirmed);
        assertThat(end.exhausted()).isTrue();
        assertThat(confirmed).containsExactlyElementsOf(expected);
        var done = api.json("POST", memberPath, JsonMapperFactory.shared().valueToTree(Map.of(
                "manifestSha256", manifest, "checkpointToken", end.token())));
        assertThat(done.path("complete").asBoolean()).isTrue();
        assertThat(done.path("planSha256").asText()).isEqualTo(first.planSha256());
        assertThat(api.get(API).path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
    }

    private static Duration remainingUntil(Instant deadline) {
        Duration remaining = Duration.between(Instant.now(), deadline);
        if (remaining.isNegative() || remaining.isZero()) {
            throw new IllegalStateException("Dataset retirement observation deadline already elapsed: " + deadline);
        }
        return remaining;
    }

    private static void requireSnapshotMetadata(JsonNode metadata, String snapshot, String icebergSnapshot) {
        assertThat(metadata.path("state").asText()).isEqualTo("PUBLISHED");
        assertThat(metadata.path("readStrategy").asText()).isEqualTo("SNAPSHOT");
        assertThat(metadata.path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
        for (String absent : List.of("jobId", "generation", "splitRowCounts", "orderVersion", "epoch")) {
            assertThat(metadata.path(absent).isNull() || metadata.path(absent).isMissingNode()).isTrue();
        }
        assertThat(metadata.path("manifestSha256").asText()).matches("[0-9a-f]{64}");
        Map<String, String> snapshots = icebergSnapshot == null ? Map.of(SOURCE, snapshot)
                : Map.of(SOURCE, snapshot, ICEBERG_SOURCE, icebergSnapshot);
        Map<String, String> formats = icebergSnapshot == null ? Map.of(SOURCE, "PAIMON")
                : Map.of(SOURCE, "PAIMON", ICEBERG_SOURCE, "ICEBERG");
        requireSourceVersions(metadata.path("sourceVersions"), snapshots, formats);
    }

    static void requireSourceVersions(JsonNode observed, Map<String, String> snapshots, Map<String, String> formats) {
        assertThat(formats.keySet()).isEqualTo(snapshots.keySet());
        var expected = snapshots.entrySet().stream().sorted(Map.Entry.comparingByKey(
                org.pangrova.common.text.Utf8Order::compareUnsigned))
                .map(row -> Map.of("sourceId", row.getKey(), "format", formats.get(row.getKey()),
                        "snapshot", row.getValue())).toList();
        JsonNode canonical = JsonMapperFactory.shared().valueToTree(expected);
        assertThat(observed).isEqualTo(canonical);
    }

    private static void readAndDrain(IndependentLocalProcesses processes, IndependentDatasetSnapshotE2ETest.Api api,
            DataSource db, JsonNode request, List<Long> expected) throws Exception {
        var opened = api.json("POST", API + "/open-snapshot", request);
        assertThat(opened.path("manifestSha256")).isEqualTo(request.path("manifestSha256"));
        String readId = opened.path("readId").asText();
        assertThat(readId).isNotBlank();
        var result = JsonMapperFactory.shared().treeToValue(opened.path("resultEndpoint"), ResultEndpoint.class);
        assertThat(result.protocol()).isEqualTo(FLIGHT.value());
        var actual = new ArrayList<Long>();
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
             var stream = client.openResult(result, opened.path("admissionDeadlineEpochMs").asLong())) {
            assertThat(stream.columns()).extracting(column -> column.name()).containsExactly("id");
            while (stream.next()) actual.add(((Number) stream.value(0)).longValue());
        }
        // Ordinary snapshots guarantee exact rows, not a global row order.
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        await("ordinary snapshot query terminal success").atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(processes.status(readId).state()).isEqualTo("FINISHED"));
        assertThat(api.request("DELETE", "/v1/training-datasets/reads/" + readId, null).statusCode())
                .isEqualTo(204);
        await("ordinary retained snapshot read drains").atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(readState(db, ProcessSecurityAuthority.TENANT, readId)).isEqualTo("DRAINED"));
    }

    static String readState(DataSource db, String tenant, String readId) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement(
                "SELECT state FROM training_dataset_read_leases WHERE tenant_id=? AND read_id=?")) {
            query.setString(1, tenant);
            query.setString(2, readId);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                String state = rows.getString(1);
                assertThat(rows.next()).isFalse();
                return state;
            }
        }
    }

    private static void publish(IndependentLocalProcesses processes, int version, String snapshot,
            String icebergSnapshot, Instant until) throws Exception {
        Map<String, String> sourceSnapshots = icebergSnapshot == null ? Map.of(SOURCE, snapshot)
                : Map.of(SOURCE, snapshot, ICEBERG_SOURCE, icebergSnapshot);
        String sql = icebergSnapshot == null ? "SELECT id FROM " + SOURCE
                : "SELECT p.id AS id FROM " + SOURCE + " p JOIN " + ICEBERG_SOURCE + " i ON p.id=i.id";
        String definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", sourceSnapshots, "source_query", sql,
                "schema", Map.of("id", "BIGINT"), "lineage", List.copyOf(sourceSnapshots.keySet()),
                "retention_until_epoch_ms", until.toEpochMilli(), "read_strategy", "SNAPSHOT"));
        processes.query("CREATE TRAINING DATASET " + DATASET + " VERSION " + version + " AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION " + version, FLIGHT);
    }

    private static long activeIcebergOwners(IndependentLocalProcesses processes, String snapshot) throws Exception {
        return scalar(processes, "SELECT COUNT(*) FROM " + ICEBERG_SOURCE
                + "$refs WHERE type='TAG' AND snapshot_id=" + snapshot);
    }

    private static long scalar(IndependentLocalProcesses processes, String sql) throws Exception {
        try (var c = processes.openJdbc(); var query = c.createStatement(); var rows = query.executeQuery(sql)) {
            assertThat(rows.next()).isTrue();
            long value = rows.getLong(1);
            assertThat(rows.next()).isFalse();
            return value;
        }
    }

    private static long activeOwners(DataSource db, String fingerprint) throws Exception {
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT count(*) FROM paimon_retained_publication_owners
                WHERE tenant_id=? AND fingerprint=? AND owner_id LIKE 'training-dataset:%' AND revoked_at IS NULL
                """)) {
            q.setString(1, ProcessSecurityAuthority.TENANT);
            q.setString(2, fingerprint);
            try (var r = q.executeQuery()) {
                assertThat(r.next()).isTrue();
                return r.getLong(1);
            }
        }
    }
}
