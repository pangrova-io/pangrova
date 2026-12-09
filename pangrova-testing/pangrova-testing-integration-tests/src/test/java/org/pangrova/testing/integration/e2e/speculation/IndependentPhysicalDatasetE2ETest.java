package org.pangrova.testing.integration.e2e.speculation;

import com.fasterxml.jackson.databind.JsonNode;

import java.net.URI;
import java.nio.file.Path;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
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
import org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.testing.integration.catalog.IcebergJdbcPublicationIntegrationTest;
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
import static org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN;

/** Independent packaged Coordinator, Native Worker, versioned object service and actual Flight. */
@E2ETest
class IndependentPhysicalDatasetE2ETest extends ContainerTestBase {
    private static final String SOURCE = "lake.db.docs";
    private static final String DATASET = "spec_catalog.default.physical_dataset";
    private static final String API = "/v1/training-datasets/spec_catalog/default/physical_dataset/versions/1";
    private static final String MEMBER = API + "/qualification/physical-member";
    private static final String MEMBERS = API + "/qualification/physical-members";
    private static final String PAGE = API + "/qualification/physical-page";

    @TempDir Path spool;

    @Test
    void exactPhysicalPagesResumeAcrossIndependentCoordinatorAndWorkerRestart() throws Exception {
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
                processes.allowCatalog("lake", "db");
                processes.enablePhysicalDatasetQualification();
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                var db = processes.metadataDataSource();
                String database;
                String schema;
                try (var connection = db.getConnection()) {
                    database = connection.getMetaData().getURL().split("\\?", 2)[0];
                    schema = connection.getSchema();
                }
                processes.command("CREATE CATALOG lake WITH ('connector'='iceberg','type'='jdbc',"
                        + "'uri'='" + database.replace("'", "''") + "','jdbc.user'='pangrova',"
                        + "'jdbc.password'='pangrova_test','jdbc.schema-version'='V1',"
                        + "'jdbc.currentSchema'='" + schema + "','warehouse'='s3://fixture-bucket/warehouse',"
                        + "'native.storage.s3.endpoint'='" + endpoint + "','native.storage.s3.region'='us-east-1',"
                        + "'native.storage.s3.path-style-access'='true','native.storage.s3.tls-enabled'='false',"
                        + "'native.storage.s3.access-key'='minioadmin','native.storage.s3.secret-key'='minioadmin')",
                        ResultProtocol.GRPC_TLS);
                var deployed = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake").orElseThrow();
                var catalog = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", deployed.incarnationId(),
                        deployed.revision()), "iceberg", deployed.properties(), deployed.allowedTenants());
                var snapshots = IcebergJdbcPublicationIntegrationTest.publishForSql(db, catalog,
                        ProcessSecurityAuthority.TENANT, ProcessSecurityAuthority.USER,
                        () -> new S3ObjectStoreAccessorProvider(credentials), spool);
                publish(processes, snapshots.second());
                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                var metadata = api.get(API);
                assertThat(metadata.path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
                String manifest = metadata.path("manifestSha256").asText();
                assertThat(manifest).matches("[0-9a-f]{64}");
                var first = discover(api, manifest, null);
                assertThat(first.confirmedPosition()).isEqualTo(-1);
                var durablePlan = first.planSha256();
                assertSealed(db, durablePlan, manifest);
                var allocated = discoverBothMembers(api, manifest, durablePlan);
                assertThat(allocated.get(0)).isEqualTo(first);
                // Independent assignment can read the second real SDK-published
                // member without claiming that the first has been consumed.
                var secondSample = new ArrayList<Long>();
                var independentlyRead = readAndConfirm(processes, api, manifest, allocated.get(1), 2, secondSample);
                assertThat(independentlyRead.exhausted()).isTrue();
                assertThat(secondSample).hasSize(1);
                var confirmed = new ArrayList<Long>();
                // Two real SDK-published objects each contain one row. A full page does not imply EOF.
                var checkpoint = readAndConfirm(processes, api, manifest, first, 1, confirmed);
                assertThat(checkpoint.confirmedPosition()).isZero();
                assertThat(checkpoint.exhausted()).isFalse();
                assertThat(confirmed).hasSize(1);

                Path applicationJournal = spool.resolve("application-progress.json");
                commitApplication(applicationJournal, checkpoint, confirmed);

                processes.restartQueryCoordinator();
                var reopenedApi = new IndependentDatasetSnapshotE2ETest.Api(processes);
                assertThat(discoverBothMembers(reopenedApi, manifest, durablePlan)).isEqualTo(allocated);
                processes.startSecondWorker();
                // The original Worker is gracefully removed for the continuation; the second
                // independently packaged Native Worker must serve the same sealed plan alone.
                processes.stopAndRestartFirstWorker(() -> resumeOnSurvivingWorker(
                        processes, db, durablePlan, manifest, first, applicationJournal));
                var completed = loadApplication(applicationJournal);
                assertThat(completed.checkpoint().exhausted()).isTrue();
                assertThat(completed.values()).containsExactlyInAnyOrder(7L, 9L);
                var done = api.json("POST", MEMBER, request(manifest, completed.checkpoint().token(), null));
                assertThat(done.path("complete").asBoolean()).isTrue();
                assertThat(done.path("planSha256").asText()).isEqualTo(durablePlan);
                assertThat(done.path("checkpointToken").isNull()).isTrue();
                assertThat(api.get(API).path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Physical Dataset diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void resumeOnSurvivingWorker(IndependentLocalProcesses processes, DataSource db,
            String durablePlan, String manifest, DatasetPhysicalSplitPlan.Checkpoint first, Path applicationJournal)
            throws Exception {
        var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
        assertSealed(db, durablePlan, manifest);
        var restored = loadApplication(applicationJournal);
        var checkpoint = restored.checkpoint();
        assertThat(discover(api, manifest, checkpoint.token())).isEqualTo(checkpoint);

        // Replay the first page independently on the surviving Worker: its row and physical position
        // must reproduce the already committed application sample, without advancing the journal.
        var replay = new ArrayList<Long>();
        var replayed = readAndConfirm(processes, api, manifest, first, 1, replay);
        assertThat(replayed).isEqualTo(checkpoint);
        assertThat(replay).containsExactlyElementsOf(restored.values());
        assertThat(loadApplication(applicationJournal)).isEqualTo(restored);

        var confirmed = new ArrayList<>(restored.values());
        checkpoint = readAndConfirm(processes, api, manifest, checkpoint, 1, confirmed);
        assertThat(checkpoint.exhausted()).isTrue();
        assertThat(confirmed).hasSize(1);
        commitApplication(applicationJournal, checkpoint, confirmed);
        var second = discover(api, manifest, loadApplication(applicationJournal).checkpoint().token());
        assertThat(second.planSha256()).isEqualTo(durablePlan);
        assertThat(second.memberId()).isNotEqualTo(first.memberId());
        checkpoint = readAndConfirm(processes, api, manifest, second, 2, confirmed);
        assertThat(checkpoint.exhausted()).isTrue();
        commitApplication(applicationJournal, checkpoint, confirmed);
    }

    private record ApplicationProgress(DatasetPhysicalSplitPlan.Checkpoint checkpoint, List<Long> values) {}

    /** A trial consumer atomically commits its samples and checkpoint together, not on dispatch. */
    private static void commitApplication(Path journal, DatasetPhysicalSplitPlan.Checkpoint checkpoint,
            List<Long> values) throws Exception {
        var staging = Files.createTempFile(journal.getParent(), "application-progress-", ".json");
        try {
            Files.write(staging, JsonMapperFactory.shared().writeValueAsBytes(Map.of(
                    "checkpoint", checkpoint.token(), "values", values)));
            Files.move(staging, journal, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(staging);
        }
    }

    private static ApplicationProgress loadApplication(Path journal) throws Exception {
        var saved = JsonMapperFactory.shared().readTree(Files.readAllBytes(journal));
        var values = new ArrayList<Long>();
        saved.path("values").forEach(value -> values.add(value.longValue()));
        return new ApplicationProgress(
                DatasetPhysicalSplitPlan.Checkpoint.fromToken(saved.path("checkpoint").asText()), List.copyOf(values));
    }

    private static void publish(IndependentLocalProcesses processes, long snapshot) throws Exception {
        var definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", Map.of(SOURCE, Long.toString(snapshot)),
                "source_query", "SELECT id, id AS companion FROM " + SOURCE,
                "schema", Map.of("id", "BIGINT", "companion", "BIGINT"),
                "lineage", List.of(SOURCE), "retention_until_epoch_ms", Instant.now().plus(Duration.ofMinutes(15))
                        .toEpochMilli(), "read_strategy", "SNAPSHOT"));
        processes.query("CREATE TRAINING DATASET " + DATASET + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", ResultProtocol.GRPC_TLS);
        processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION 1", ResultProtocol.GRPC_TLS);
    }

    private static JsonNode request(String manifest, String token, Integer maxRows) {
        var request = JsonMapperFactory.shared().createObjectNode().put("manifestSha256", manifest);
        if (token == null) request.putNull("checkpointToken");
        else request.put("checkpointToken", token);
        if (maxRows != null) request.put("maxRows", maxRows);
        return request;
    }

    private static List<DatasetPhysicalSplitPlan.Checkpoint> discoverBothMembers(
            IndependentDatasetSnapshotE2ETest.Api api, String manifest, String plan) throws Exception {
        var request = JsonMapperFactory.shared().createObjectNode().put("manifestSha256", manifest)
                .putNull("after").put("limit", 1);
        var first = api.json("POST", MEMBERS, request);
        assertThat(first.path("manifestSha256").asText()).isEqualTo(manifest);
        assertThat(first.path("planSha256").asText()).isEqualTo(plan);
        assertThat(first.path("checkpointTokens").size()).isOne();
        var initial = DatasetPhysicalSplitPlan.Checkpoint.fromToken(first.path("checkpointTokens").get(0).asText());
        assertThat(initial.confirmedPosition()).isEqualTo(-1);
        assertThat(first.path("nextMemberId").asText()).isEqualTo(initial.memberId());
        request.putObject("after").put("planSha256", plan).put("lastMemberId", initial.memberId());
        var second = api.json("POST", MEMBERS, request);
        assertThat(second.path("checkpointTokens").size()).isOne();
        assertThat(second.path("nextMemberId").isNull()).isTrue();
        var remaining = DatasetPhysicalSplitPlan.Checkpoint.fromToken(second.path("checkpointTokens").get(0).asText());
        assertThat(remaining.planSha256()).isEqualTo(plan);
        assertThat(remaining.memberId()).isNotEqualTo(initial.memberId());
        assertThat(remaining.confirmedPosition()).isEqualTo(-1);
        return List.of(initial, remaining);
    }

    private static DatasetPhysicalSplitPlan.Checkpoint discover(IndependentDatasetSnapshotE2ETest.Api api,
            String manifest, String token) throws Exception {
        return discover(api, MEMBER, manifest, token);
    }

    static DatasetPhysicalSplitPlan.Checkpoint discover(IndependentDatasetSnapshotE2ETest.Api api,
            String memberPath, String manifest, String token) throws Exception {
        var member = api.json("POST", memberPath, request(manifest, token, null));
        assertThat(member.path("manifestSha256").asText()).isEqualTo(manifest);
        assertThat(member.path("complete").asBoolean()).isFalse();
        var cursor = DatasetPhysicalSplitPlan.Checkpoint.fromToken(member.path("checkpointToken").asText());
        assertThat(cursor.planSha256()).isEqualTo(member.path("planSha256").asText());
        return cursor;
    }

    private static DatasetPhysicalSplitPlan.Checkpoint readAndConfirm(IndependentLocalProcesses processes,
            IndependentDatasetSnapshotE2ETest.Api api, String manifest,
            DatasetPhysicalSplitPlan.Checkpoint checkpoint, int maxRows, List<Long> confirmed) throws Exception {
        return readAndConfirm(processes, api, PAGE, manifest, checkpoint, maxRows, confirmed, true);
    }

    static DatasetPhysicalSplitPlan.Checkpoint readAndConfirm(IndependentLocalProcesses processes,
            IndependentDatasetSnapshotE2ETest.Api api, String pagePath, String manifest,
            DatasetPhysicalSplitPlan.Checkpoint checkpoint, int maxRows, List<Long> confirmed) throws Exception {
        return readAndConfirm(processes, api, pagePath, manifest, checkpoint, maxRows, confirmed, false);
    }

    private static DatasetPhysicalSplitPlan.Checkpoint readAndConfirm(IndependentLocalProcesses processes,
            IndependentDatasetSnapshotE2ETest.Api api, String pagePath, String manifest,
            DatasetPhysicalSplitPlan.Checkpoint checkpoint, int maxRows, List<Long> confirmed, boolean project)
            throws Exception {
        var page = readAndObservePage(processes, api, pagePath, manifest, checkpoint, maxRows, List.of("id"), project);
        confirmed.addAll(page.ids());
        return page.checkpoint();
    }

    /** Values and position come only from a complete actual Flight page whose read has physically drained. */
    record ObservedPage(String readId, DatasetPhysicalSplitPlan.Checkpoint checkpoint,
            List<String> columns, List<List<Long>> rows) {
        List<Long> ids() {
            int ordinal = columns.indexOf("id");
            return rows.stream().map(row -> row.get(ordinal)).toList();
        }
    }

    /** Same actual admitted read lifecycle for each requested numeric projection. */
    static ObservedPage readAndObservePage(IndependentLocalProcesses processes,
            IndependentDatasetSnapshotE2ETest.Api api, String pagePath, String manifest,
            DatasetPhysicalSplitPlan.Checkpoint checkpoint, int maxRows, List<String> columns, boolean project)
            throws Exception {
        var request = (com.fasterxml.jackson.databind.node.ObjectNode) request(manifest, checkpoint.token(), maxRows);
        if (project) {
            var projection = request.putArray("columns");
            columns.forEach(projection::add);
        }
        var receipt = api.json("POST", pagePath, request);
        var read = receipt.path("read");
        var scope = receipt.path("scope");
        assertThat(read.path("manifestSha256").asText()).isEqualTo(manifest);
        assertThat(scope.path("checkpointToken").asText()).isEqualTo(checkpoint.token());
        assertThat(scope.path("maxRows").asInt()).isEqualTo(maxRows);
        assertThat(scope.path("columns")).isEqualTo(JsonMapperFactory.shared().valueToTree(columns));
        assertThat(scope.path("schemaSha256").asText()).matches("[0-9a-f]{64}");
        var endpoint = JsonMapperFactory.shared().treeToValue(read.path("resultEndpoint"), ResultEndpoint.class);
        assertThat(endpoint.protocol()).isEqualTo(ResultProtocol.GRPC_TLS.value());
        var pending = new ArrayList<List<Long>>();
        var expected = new ArrayList<String>();
        expected.add(PHYSICAL_ROW_POSITION_COLUMN);
        expected.addAll(columns);
        long position = checkpoint.confirmedPosition();
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
             var stream = client.openResult(endpoint, read.path("admissionDeadlineEpochMs").asLong())) {
            assertThat(stream.columns()).extracting(column -> column.name()).containsExactlyElementsOf(expected);
            while (stream.next()) {
                long next = ((Number) stream.value(0)).longValue();
                assertThat(next).isGreaterThan(position);
                position = next;
                var values = new ArrayList<Long>();
                for (int index = 0; index < columns.size(); index++) {
                    values.add(((Number) stream.value(index + 1)).longValue());
                }
                pending.add(List.copyOf(values));
                assertThat(pending.size()).isLessThanOrEqualTo(maxRows);
            }
        }
        String readId = read.path("readId").asText();
        assertThat(readId).isNotBlank();
        await("Native physical page query finished").atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(processes.status(readId).state()).isEqualTo("FINISHED"));
        assertThat(api.request("DELETE", "/v1/training-datasets/reads/" + readId, null).statusCode()).isEqualTo(204);
        await("Physical Dataset read lease physically drained").atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(IndependentPaimonDatasetSnapshotE2ETest.readState(processes.metadataDataSource(),
                        ProcessSecurityAuthority.TENANT, readId)).isEqualTo("DRAINED"));
        // Application confirms only the fully consumed, terminal-success page; no dispatch ACK advances it.
        return new ObservedPage(readId, new DatasetPhysicalSplitPlan.Checkpoint(
                checkpoint.planSha256(), checkpoint.memberId(), position, pending.size() < maxRows),
                List.copyOf(columns), List.copyOf(pending));
    }

    private static void assertSealed(DataSource source, String plan, String manifest) throws Exception {
        try (var c = source.getConnection(); var query = c.prepareStatement("""
                SELECT plan_sha256, logical_manifest_sha256, member_count, page_count
                FROM dataset_physical_split_manifests WHERE tenant_id=? AND catalog_name='spec_catalog'
                AND schema_name='default' AND dataset_name='physical_dataset' AND version=1
                """)) {
            query.setString(1, ProcessSecurityAuthority.TENANT);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo(plan);
                assertThat(rows.getString(2)).isEqualTo(manifest);
                assertThat(rows.getInt(3)).isEqualTo(2);
                assertThat(rows.getInt(4)).isOne();
                assertThat(rows.next()).isFalse();
            }
        }
    }
}
