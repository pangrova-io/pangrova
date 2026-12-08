package org.pangrova.testing.integration.e2e.speculation;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan;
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

/** Independent real managed Lance SDK, versioned S3-compatible storage, Native Worker and Flight qualification. */
@E2ETest
class IndependentLancePartitionDatasetE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String CATALOG = "lance_physical";
    private static final String SOURCE = CATALOG + ".default.records";
    private static final String DATASET = "spec_catalog.default.partition_dataset";
    private static final String API = "/v1/training-datasets/spec_catalog/default/partition_dataset/versions/1";
    private static final String MEMBER = API + "/qualification/physical-member";
    private static final String PAGE = API + "/qualification/physical-page";

    @Test
    void retainedManifestPartitionPagesReplayAndDrainAcrossIndependentProcesses() throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            objects.start();
            var endpoint = URI.create("http://" + objects.getHost() + ":" + objects.getMappedPort(9000));
            var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("minioadmin", "minioadmin"));
            try (var s3 = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(credentials).build()) {
                s3.createBucket(r -> r.bucket("fixture-bucket"));
                s3.putBucketVersioning(r -> r.bucket("fixture-bucket").versioningConfiguration(v ->
                        v.status(BucketVersioningStatus.ENABLED)));
            }
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enablePhysicalDatasetQualification();
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                processes.command("CREATE CATALOG " + CATALOG + " WITH ('connector'='lance',"
                        + "'warehouse'='s3://fixture-bucket/warehouse',"
                        + "'native.storage.s3.endpoint'='" + endpoint + "','native.storage.s3.region'='us-east-1',"
                        + "'native.storage.s3.path-style-access'='true','native.storage.s3.tls-enabled'='false',"
                        + "'native.storage.s3.access-key'='minioadmin','native.storage.s3.secret-key'='minioadmin')",
                        FLIGHT);
                processes.command("CREATE SCHEMA IF NOT EXISTS " + CATALOG + ".default", FLIGHT);
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, score BIGINT)", FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (1, 10), (2, 20), (3, 30)", FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (4, 40), (5, 50)", FLIGHT);
                long snapshot = acceptedVersion(processes.metadataDataSource());
                assertThat(snapshot).isPositive();
                processes.command("INSERT INTO " + SOURCE + " VALUES (99, 990)", FLIGHT);
                publish(processes, snapshot);
                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                var metadata = api.get(API);
                assertThat(metadata.path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
                String manifest = metadata.path("manifestSha256").asText();
                var initial = IndependentPhysicalDatasetE2ETest.discover(api, MEMBER, manifest, null);
                var initialRows = new ArrayList<Long>();
                var first = IndependentPhysicalDatasetE2ETest.readAndConfirm(
                        processes, api, PAGE, manifest, initial, 1, initialRows);
                assertThat(initialRows).hasSize(1);
                assertThat(first.exhausted()).isFalse();
                // A transport close is separate from the application's confirmed cursor.
                closeUnconsumed(processes, api, manifest, initial);
                processes.restartQueryCoordinator();
                processes.startSecondWorker();
                var reopened = new IndependentDatasetSnapshotE2ETest.Api(processes);
                assertThat(IndependentPhysicalDatasetE2ETest.discover(reopened, MEMBER, manifest, null))
                        .isEqualTo(initial);
                var replayRows = new ArrayList<Long>();
                var replay = IndependentPhysicalDatasetE2ETest.readAndConfirm(
                        processes, reopened, PAGE, manifest, initial, 1, replayRows);
                assertThat(replay).isEqualTo(first);
                assertThat(replayRows).isEqualTo(initialRows);
                var rows = new ArrayList<>(initialRows);
                drainRemaining(processes, reopened, manifest, first, rows);
                assertThat(rows).containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L);
                assertThat(reopened.get(API).path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance partition diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static long acceptedVersion(DataSource db) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT visible_version FROM managed_source_heads
                WHERE catalog_name=? AND schema_name='default' AND table_name='records'
                """)) {
            query.setString(1, CATALOG);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                long snapshot = rows.getLong(1);
                assertThat(rows.next()).isFalse();
                return snapshot;
            }
        }
    }

    private static void publish(IndependentLocalProcesses processes, long snapshot) throws Exception {
        String definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", Map.of(SOURCE, Long.toString(snapshot)),
                "source_query", "SELECT id FROM " + SOURCE + " WHERE score >= 0",
                "schema", Map.of("id", "BIGINT"), "lineage", List.of(SOURCE),
                "retention_until_epoch_ms", Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli(),
                "read_strategy", "SNAPSHOT"));
        processes.query("CREATE TRAINING DATASET " + DATASET + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION 1", FLIGHT);
    }

    private static void closeUnconsumed(IndependentLocalProcesses processes, IndependentDatasetSnapshotE2ETest.Api api,
            String manifest, DatasetPhysicalSplitPlan.Checkpoint checkpoint) throws Exception {
        var request = JsonMapperFactory.shared().createObjectNode().put("manifestSha256", manifest)
                .put("checkpointToken", checkpoint.token()).put("maxRows", 2);
        var receipt = api.json("POST", PAGE, request);
        String readId = receipt.path("read").path("readId").asText();
        assertThat(readId).isNotBlank();
        assertThat(api.request("DELETE", "/v1/training-datasets/reads/" + readId, null).statusCode()).isEqualTo(204);
        await("unconsumed Native partition endpoint closes and drains").atMost(Duration.ofSeconds(60))
                .untilAsserted(() -> assertThat(IndependentPaimonDatasetSnapshotE2ETest.readState(
                        processes.metadataDataSource(), ProcessSecurityAuthority.TENANT, readId)).isEqualTo("DRAINED"));
    }

    private static void drainRemaining(IndependentLocalProcesses processes, IndependentDatasetSnapshotE2ETest.Api api,
            String manifest, DatasetPhysicalSplitPlan.Checkpoint cursor, List<Long> rows) throws Exception {
        // A full last page is not completion; use member EOF then the manifest successor.
        for (int step = 0; step < 32; step++) {
            if (!cursor.exhausted()) {
                cursor = IndependentPhysicalDatasetE2ETest.readAndConfirm(processes, api, PAGE, manifest, cursor, 2, rows);
            }
            if (!cursor.exhausted()) continue;
            var next = api.json("POST", MEMBER, JsonMapperFactory.shared().createObjectNode()
                    .put("manifestSha256", manifest).put("checkpointToken", cursor.token()));
            assertThat(next.path("planSha256").asText()).isEqualTo(cursor.planSha256());
            if (next.path("complete").asBoolean()) {
                assertThat(next.path("checkpointToken").isNull()).isTrue();
                return;
            }
            var nextCursor = DatasetPhysicalSplitPlan.Checkpoint.fromToken(next.path("checkpointToken").asText());
            assertThat(nextCursor.memberId()).isNotEqualTo(cursor.memberId());
            assertThat(nextCursor.confirmedPosition()).isEqualTo(-1);
            cursor = nextCursor;
        }
        throw new AssertionError("Retained partition iteration did not reach EOF");
    }
}
