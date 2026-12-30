package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.testing.integration.catalog.DatasetProducerConsistencyFixture;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.client.http.DatasetClient;
import org.pangrova.client.http.DatasetRangeCheckpointCodec;
import org.pangrova.client.jdbc.PangrovaConnection;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.server.coordinator.bootstrap.MaterializedDatasetQualificationMain;
import org.pangrova.server.coordinator.bootstrap.MaterializedDatasetQualificationMain.Probe;
import org.pangrova.testing.integration.catalog.IcebergJdbcPublicationIntegrationTest;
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

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Original private physical qualification over real mixed retained sources, never a public release proof. */
@E2ETest
class IndependentMixedPhysicalDatasetE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String WHOLE_SOURCE = "lake.db.docs";
    private static final String ARCHIVE = "ice_archive.db.docs";
    private static final String PARTITION_SOURCE = "lance_physical.default.records";
    private static final String DATASET = "spec_catalog.default.mixed_physical_dataset";
    private static final String API = "/v1/training-datasets/spec_catalog/default/mixed_physical_dataset/versions/1";
    private static final String MEMBERS = API + "/qualification/physical-members";
    private static final String PAGE = API + "/qualification/physical-page";
    private static final int MAX_MEMBERS = 16;
    private static final int MAX_PAGES_PER_MEMBER = 16;
    private static final List<Long> LANCE_ROWS = List.of(101L, 102L, 103L, 104L, 105L);

    @TempDir Path drafts;

    @org.junit.jupiter.api.Tag("native-runtime-owner")
    @Test
    void exactIcebergAndLanceMembersReopenAcrossIndependentNativeProcesses() throws Exception {
        qualify(Map.of("lake", "iceberg"));
    }

    @org.junit.jupiter.api.Tag("native-runtime-owner")
    @Test
    void exactPaimonAppendAndLanceMembersReopenAcrossIndependentNativeProcesses() throws Exception {
        qualify(Map.of("lake", "paimon"));
    }

    @org.junit.jupiter.api.Tag("native-runtime-owner")
    @Test
    void threeFormatSnapshotRetainsEqualValuesFromSeparateCatalogs() throws Exception {
        qualify(Map.of("lake", "paimon", "ice_archive", "iceberg"));
    }

    @org.junit.jupiter.api.Tag("native-runtime-owner")
    @Test
    void threeFormatMaterializationRetainsTheOriginalSelections() throws Exception {
        qualify(Map.of("lake", "paimon", "ice_archive", "iceberg"), Scenario.TERMINAL);
    }

    @ResourceLock("pangrova-shuffle-acceptance-aws-properties")
    @org.junit.jupiter.api.Tag("native-runtime-owner")
    @Test
    void threeFormatGroupedMaterializationUsesRetainedShuffleProducers() throws Exception {
        qualify(Map.of("lake", "paimon", "ice_archive", "iceberg"), Scenario.COMPUTE);
    }

    @Test
    void joinsAndAggregatesThreeHistoricalFormatsAfterAllHeadsAdvance() throws Exception {
        qualify(Map.of("lake", "paimon", "ice_archive", "iceberg"), Scenario.HISTORICAL_JOIN);
    }

    private enum Scenario { PHYSICAL, TERMINAL, COMPUTE, HISTORICAL_JOIN }

    private void qualify(Map<String, String> wholeCatalogs) throws Exception {
        qualify(wholeCatalogs, Scenario.PHYSICAL);
    }

    private void qualify(Map<String, String> wholeCatalogs, Scenario scenario) throws Exception {
        var expected = new ArrayList<>(LANCE_ROWS);
        wholeCatalogs.forEach((name, format) -> expected.add(7L));
        var firstTarget = new AtomicReference<URI>();
        var secondTarget = new AtomicReference<URI>();
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var firstWorker = new ProcessWorkerHttpRelay(firstTarget::get);
             var secondWorker = new ProcessWorkerHttpRelay(secondTarget::get);
             var processes = scenario == Scenario.COMPUTE ? IndependentLocalProcesses.indexedRemoteShuffle()
                     : IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var relays = List.of(firstWorker, secondWorker);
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
                wholeCatalogs.keySet().forEach(name -> processes.allowCatalog(name, "db"));
                processes.allowCatalog("lance_physical", "default");
                if (scenario == Scenario.PHYSICAL) processes.enablePhysicalDatasetQualification();
                if (scenario == Scenario.PHYSICAL && wholeCatalogs.size() == 2) {
                    processes.enableRetainedExternalMediaQualification();
                    processes.enableInsertOnlyWriter("spec_catalog", "multi_external_media");
                }
                var observeReads = new java.util.concurrent.atomic.AtomicBoolean();
                processes.reports().mapWorkerHttpPorts(worker -> {
                    if (!observeReads.get()) return worker.httpPort();
                    boolean initial = worker.workerId().equals("local-worker-1");
                    (initial ? firstTarget : secondTarget).set(
                            URI.create("http://" + worker.httpHost() + ":" + worker.httpPort()));
                    return (initial ? firstWorker : secondWorker).port();
                });
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.enrollOrdinaryWorkers();
                processes.createSourceCatalog();
                var db = processes.metadataDataSource();
                var snapshots = new java.util.TreeMap<String, String>();
                for (var item : new java.util.TreeMap<>(wholeCatalogs).entrySet()) {
                    long version = publishWholeSource(processes, db, item.getKey(), item.getValue(), endpoint, credentials);
                    snapshots.put(item.getKey() + ".db.docs", Long.toString(version));
                }
                snapshots.put(PARTITION_SOURCE, Long.toString(publishLanceSource(processes, db, endpoint)));
                if (scenario == Scenario.HISTORICAL_JOIN) {
                    processes.startSecondWorker();
                    processes.enrollOrdinaryWorkers();
                    verifyJoin(processes, snapshots, List.of(List.of(7L, 3L, 309L)));
                    verifyJoin(processes, Map.of(), List.of(List.of(7L, 4L, 1308L), List.of(9L, 4L, 1308L)));
                    assertThat(processes.reports().forwardingFailures()).isEmpty();
                    return;
                }
                observeReads.set(true);
                if (scenario == Scenario.COMPUTE || scenario == Scenario.TERMINAL) {
                    var mode = scenario == Scenario.COMPUTE ? Probe.COMPUTE : Probe.TERMINAL;
                    var oracle = mode == Probe.COMPUTE ? expected.stream().distinct().toList() : expected;
                    var replay = verifyMaterialization(processes, snapshots, oracle, relays, mode);
                    if (mode == Probe.COMPUTE) {
                        var terminal = verifyMaterialization(processes, snapshots, expected, relays, Probe.TERMINAL);
                        verifyPublicExport(processes, snapshots, expected, terminal, replay);
                    }
                    return;
                }
                processes.restartWorker("local-worker-1");
                publishDataset(processes, snapshots);
                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                String manifest = assertMetadata(api, snapshots);
                var allocated = discoverMembers(api, manifest);
                assertSealed(db, manifest, allocated);
                var first = read(processes, api, manifest, allocated.get(0));
                assertThat(first.ids()).hasSize(1);
                assertThat(first.checkpoint().exhausted()).isFalse();
                var original = observedSplit(relays, first.readId(), snapshots);

                processes.restartQueryCoordinator();
                processes.startSecondWorker();
                var reopened = new IndependentDatasetSnapshotE2ETest.Api(processes);
                // The original process is absent during replay and all remaining pages.
                var verified = new ArrayList<Long>();
                processes.stopAndRestartFirstWorker(() -> verified.addAll(resume(processes, reopened, manifest,
                        snapshots, wholeCatalogs, expected, allocated, first, original, relays)));
                assertThat(assertMetadata(reopened, snapshots)).isEqualTo(manifest);
                assertSealed(db, manifest, allocated);
                String observationLog = processes.coordinatorLog();
                var source = LocalRuntimeArtifacts.optionalFixtureReleaseSourceCommit();
                String python = System.getProperty("pangrova.e2e.dataset.python");
                if (python != null && source.isEmpty()) {
                    throw new IllegalArgumentException("The installed client requires the signed role fixture");
                }
                if (source.isPresent()) {
                    String plan = allocated.get(0).planSha256();
                    var formats = new java.util.TreeSet<String>();
                    formats.add("LANCE");
                    wholeCatalogs.values().forEach(format -> formats.add(format.toUpperCase(java.util.Locale.ROOT)));
                    processes.restartWithPhysicalVectorAcceptance(source.orElseThrow(), String.join(":", formats),
                            manifest, plan, verified);
                    PhysicalVectorAcceptance.verify(processes, manifest, plan, allocated.stream()
                            .map(DatasetPhysicalSplitPlan.Checkpoint::token).toList(), expected);
                    if (python != null) {
                        processes.verifyInstalledPhysicalClient(Path.of(python), manifest, plan, expected.size());
                    }
                    assertSealed(db, manifest, allocated);
                    if (wholeCatalogs.size() == 2 && python != null) {
                        IndependentMultiSourceMediaAssertion.verify(processes, snapshots, expected);
                    }
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                org.awaitility.Awaitility.await("periodic observer sees all current source heads")
                        .atMost(Duration.ofSeconds(90)).untilAsserted(() -> assertObservationState(db, snapshots.keySet()));
                assertThat(observationLog).doesNotContain("event=table_version_observation_failed",
                        "event=table_version_observation_catalog_failed");
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Mixed physical Dataset diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyJoin(IndependentLocalProcesses processes, Map<String, String> snapshots,
            List<List<Long>> expected) throws Exception {
        String sql = "SELECT p.id, COUNT(l.id), SUM(l.id) FROM " + relation(WHOLE_SOURCE, snapshots)
                + " AS p JOIN " + relation(ARCHIVE, snapshots) + " AS i ON i.id = p.id JOIN "
                + relation(PARTITION_SOURCE, snapshots) + " AS l ON MOD(l.id, 2) = MOD(p.id, 2)"
                + " WHERE l.id > 100 GROUP BY p.id ORDER BY p.id";
        try (var jdbc = processes.openJdbc();
             var statement = jdbc.createStatement().unwrap(org.pangrova.client.jdbc.PangrovaStatement.class)) {
            statement.setQueryTimeout(90);
            var actual = new ArrayList<List<Long>>();
            try (var rows = statement.executeQuery(sql)) {
                while (rows.next()) {
                    actual.add(List.of(rows.getLong(1), rows.getLong(2), rows.getLong(3)));
                }
            }
            String query = statement.lastAcceptedSubmission().orElseThrow().queryId();
            org.slf4j.LoggerFactory.getLogger(IndependentMixedPhysicalDatasetE2ETest.class)
                    .info("Three-format join query={} snapshots={} rows={}", query, snapshots, actual);
            assertThat(actual).isEqualTo(expected);
            ProcessQueryResults.assertBothWorkersFinishedAndDrained(processes, query);
        }
    }

    private static String relation(String table, Map<String, String> snapshots) {
        if (snapshots.isEmpty()) return table;
        return table + " FOR VERSION AS OF " + java.util.Objects.requireNonNull(snapshots.get(table));
    }

    private static Path verifyMaterialization(IndependentLocalProcesses processes, Map<String, String> snapshots,
            List<Long> expected, List<ProcessWorkerHttpRelay> relays, Probe mode) throws Exception {
        var directory = processes.startMixedMaterializationProbe(snapshots, mode);
        MaterializedDatasetQualificationMain.write(directory.resolve("mixed.json"),
                new MaterializedDatasetQualificationMain.MixedInput(processes.authenticatedFixtureActor(),
                        ProcessSecurityAuthority.TENANT, snapshots));
        org.awaitility.Awaitility.await("private mixed export").atMost(MaterializedDatasetQualificationMain.TIMEOUT)
                .until(() -> {
                    processes.requireCoordinatorAlive();
                    return java.nio.file.Files.isRegularFile(directory.resolve("full.json"));
                });
        var publication = JsonMapperFactory.shared().readValue(directory.resolve("published.json").toFile(),
                MaterializedDatasetQualificationMain.MixedPublication.class);
        var full = IndependentMaterializedDatasetE2ETest.consume(processes, directory, "full", true);
        assertThat(full.rows()).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(full.manifest()).isEqualTo(publication.manifest());
        var range = IndependentMaterializedDatasetE2ETest.consume(processes, directory, "range", true);
        assertThat(range.manifest()).isEqualTo(full.manifest());
        assertThat(range.rows()).containsExactlyElementsOf(full.rows().subList(1, expected.size() - 1));
        String execution = new GenerationJobKey(ProcessSecurityAuthority.TENANT, publication.job()).executionId();
        var digests = new java.util.TreeMap<String, String>();
        var reports = completedAttempts(processes.metadataDataSource(), publication.job(), execution, digests);
        var observed = new java.util.TreeMap<String, String>();
        for (var relay : relays) {
            for (var transfer : relay.transfers()) {
                if (!transfer.isTaskSubmission()) continue;
                var task = transfer.submittedTask().taskRequest();
                if (!task.getAttempt().getQueryOrJobId().equals(execution)) continue;
                var submitted = task.getAttempt();
                assertThat(reports.remove(submitted.getTaskId())).isEqualTo(submitted);
                assertThat(transfer.response().get().statusCode()).isEqualTo(200);
                for (var split : task.getSplitsList()) {
                    assertThat(task.getTaskKind()).isEqualTo(mode == Probe.COMPUTE
                            ? TaskKind.TASK_KIND_SHUFFLE_WRITE : TaskKind.TASK_KIND_BACKGROUND_EXPORT);
                    assertThat(snapshots).containsEntry(split.getSourceId(), split.getSourceSnapshot());
                    if (PARTITION_SOURCE.equals(split.getSourceId())) {
                        assertThat(split.getFileDetail().getScanPartition().hasExactReadReceipts()).isTrue();
                    } else {
                        assertThat(split.hasExactSourceRevision()).isTrue();
                    }
                    observed.put(split.getSourceId(), split.getSourceSnapshot());
                }
                org.slf4j.LoggerFactory.getLogger(IndependentMixedPhysicalDatasetE2ETest.class)
                        .info("Private mixed export job={} generation={} task={} splits={} manifest={} rows={}",
                                publication.job(), publication.generation(), task.getTaskKind(), task.getSplitsCount(),
                                full.manifest(), full.rows());
            }
        }
        assertThat(observed).isEqualTo(snapshots);
        assertThat(reports).isEmpty();
        var replay = directory.resolve("export.json");
        MaterializedDatasetQualificationMain.write(replay, Map.of("mode", mode, "publication", publication,
                "sources", observed, "reports", digests, "full", full.rows(), "range", range.rows(),
                "inventory", LocalRuntimeArtifacts.hash(directory.resolve("registered-worker.pb"))));
        return replay;
    }

    private void verifyPublicExport(IndependentLocalProcesses processes, Map<String, String> snapshots,
            List<Long> expected, Path terminal, Path compute) throws Exception {
        var source = LocalRuntimeArtifacts.optionalFixtureReleaseSourceCommit();
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (source.isEmpty()) {
            if (python != null) throw new IllegalArgumentException("Installed client requires signed role fixture");
            return;
        }
        // This disposable test authority binds both observed ordered replays to the same role set.
        // Only the ordinary launcher and public clients below can establish a public acceptance result.
        Path ranges = terminal.resolveSibling("ordered-ranges.json");
        var mapper = JsonMapperFactory.shared();
        MaterializedDatasetQualificationMain.write(ranges, Map.of("terminal", mapper.readTree(terminal.toFile()),
                "compute", mapper.readTree(compute.toFile()), "projection", List.of("id"), "start", 1));
        processes.restartWithMaterializedAcceptance(source.orElseThrow(), Map.of(
                TrustedReleaseRole.DATASET_TERMINAL_EXPORT, terminal,
                TrustedReleaseRole.DATASET_COMPUTE_EXPORT, compute,
                TrustedReleaseRole.DATASET_PUBLIC_MATERIALIZED, ranges));
        String name = "lake.db.mixed_materialized";
        var sources = List.of(WHOLE_SOURCE, ARCHIVE, PARTITION_SOURCE);
        String sql = sources.stream().map(table -> "SELECT id FROM " + table)
                .collect(java.util.stream.Collectors.joining(" UNION ALL "));
        String definition = mapper.writeValueAsString(DatasetProducerConsistencyFixture.attest(Map.of("source_snapshots", snapshots,
                "source_query", sql, "schema", Map.of("id", "BIGINT"), "lineage", sources,
                "retention_until_epoch_ms", Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli(),
                "read_strategy", "MATERIALIZED")));
        processes.query("CREATE TRAINING DATASET " + name + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + name + " PUBLISH VERSION 1", FLIGHT);
        var id = new DatasetVersionId("lake", "db", "mixed_materialized", 1);
        DatasetVersionStatus status;
        List<Long> rows;
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var datasets = client.trainingDatasets();
            org.awaitility.Awaitility.await("public mixed export").atMost(Duration.ofSeconds(120))
                    .until(() -> datasets.versionStatus(id).state() == DatasetVersionState.PUBLISHED);
            status = datasets.versionStatus(id);
            assertThat(status.rowCount()).isEqualTo((long) expected.size());
            assertThat(status.sourceVersions()).hasSize(snapshots.size()).allSatisfy(sourceVersion ->
                    assertThat(snapshots).containsEntry(sourceVersion.sourceId(), sourceVersion.snapshot()));
            rows = orderedRange(datasets, status, 0, expected.size());
            assertThat(rows).containsExactlyInAnyOrderElementsOf(expected);
        }
        var cliPage = readCliPage(processes, status, rows, null);
        assertThat(cliPage.next()).isLessThan(rows.size() - 1L);
        processes.restartQueryCoordinator();
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var datasets = client.trainingDatasets();
            assertThat(datasets.versionStatus(id)).isEqualTo(status);
            assertThat(orderedRange(datasets, status, 1, rows.size() - 1))
                    .containsExactlyElementsOf(rows.subList(1, rows.size() - 1));
        }
        verifyJdbcResume(processes, status, rows, cliPage);
        while (cliPage.next() < rows.size() - 1L) {
            cliPage = readCliPage(processes, status, rows, cliPage);
        }
        assertThat(cliPage.next()).isEqualTo(rows.size() - 1L);
        if (python != null) processes.verifyInstalledMaterializedClient(Path.of(python), status.manifestSha256(), rows);
        org.slf4j.LoggerFactory.getLogger(IndependentMixedPhysicalDatasetE2ETest.class)
                .info("Public mixed export job={} generation={} manifest={} sources={} rows={}", status.jobId(),
                        status.generation(), status.manifestSha256(), status.sourceVersions(), rows);
        assertThat(processes.reports().forwardingFailures()).isEmpty();
        if (python != null) {
            org.slf4j.LoggerFactory.getLogger(IndependentMixedPhysicalDatasetE2ETest.class)
                    .info("event=three_format_grouped_materialized_installed_verified");
        }
    }

    private static void verifyJdbcResume(IndependentLocalProcesses processes, DatasetVersionStatus status,
            List<Long> expected, CliPage page) throws Exception {
        try (var connection = processes.openJdbc()) {
            var datasets = connection.unwrap(PangrovaConnection.class).trainingDatasets();
            var reopened = datasets.versionStatus(status.id());
            assertThat(reopened).isEqualTo(status);
            var original = new DatasetRangeRequest(reopened, 1, expected.size() - 1, List.of("id"));
            var checkpoint = DatasetRangeCheckpointCodec.decode(Files.readString(page.checkpoint()), original);
            var suffix = checkpoint.remainingRequest(original).orElseThrow();
            assertThat(suffix.start()).isEqualTo(page.next());
            long position = suffix.start();
            try (var cursor = datasets.openLogicalRange(suffix, Duration.ofSeconds(90))) {
                while (cursor.next()) {
                    assertThat(cursor.ordinal()).isEqualTo(position);
                    assertThat(cursor.value(0)).isEqualTo(expected.get(Math.toIntExact(position)));
                    position++;
                }
            }
            assertThat(position).isEqualTo(original.stop());
        }
    }

    private record CliPage(Path checkpoint, long next) {}

    private CliPage readCliPage(IndependentLocalProcesses processes, DatasetVersionStatus status,
            List<Long> expected, CliPage previous) throws Exception {
        var original = new DatasetRangeRequest(status, 1, expected.size() - 1, List.of("id"));
        long position = previous == null ? original.start() : previous.next();
        Path output = drafts.resolve("page-" + position + ".arrow");
        Path candidate = drafts.resolve("page-" + position + ".json");
        var options = new ArrayList<>(List.of("--dataset-action", "page", "--dataset-catalog", status.id().catalog(),
                "--dataset-schema", status.id().schema(), "--dataset-name", status.id().name(),
                "--dataset-version", Long.toString(status.id().version()), "--dataset-columns", "[\"id\"]",
                "--dataset-start", Long.toString(original.start()), "--dataset-stop", Long.toString(original.stop()),
                "--dataset-page-rows", "2", "--dataset-output", output.toString(),
                "--dataset-checkpoint-out", candidate.toString(), "--query-timeout", "90s"));
        if (previous != null) options.addAll(List.of("--dataset-checkpoint-in", previous.checkpoint().toString()));
        var receipt = processes.cliReceipt(options, true);
        assertThat(receipt.path("manifestSha256").asText()).isEqualTo(status.manifestSha256());
        assertThat(receipt.path("sha256").asText()).isEqualTo(Sha256Digests.sha256Hex(Files.readAllBytes(output)));
        assertThat(receipt.path("checkpointSha256").asText())
                .isEqualTo(Sha256Digests.sha256Hex(Files.readAllBytes(candidate)));
        var next = DatasetRangeCheckpointCodec.decode(Files.readString(candidate), original);
        assertThat(next.nextPosition()).isBetween(position + 1, Math.min(position + 2, original.stop()));
        assertThat(receipt.path("start").asLong()).isEqualTo(position);
        assertThat(receipt.path("stop").asLong()).isEqualTo(next.nextPosition());
        assertThat(receipt.path("nextPosition").asLong()).isEqualTo(next.nextPosition());
        assertThat(receipt.path("observedRows").asLong()).isEqualTo(next.nextPosition() - position);
        assertThat(receipt.path("complete").asBoolean()).isEqualTo(next.complete());
        var values = new ArrayList<Long>();
        try (var allocator = new RootAllocator(16L * 1024 * 1024);
             var input = Files.newInputStream(output);
             var ipc = new ArrowStreamReader(input, allocator)) {
            var root = ipc.getVectorSchemaRoot();
            assertThat(root.getFieldVectors()).hasSize(1);
            assertThat(root.getVector(0).getName()).isEqualTo("id");
            while (ipc.loadNextBatch()) {
                for (int row = 0; row < root.getRowCount(); row++) {
                    values.add((Long) root.getVector(0).getObject(row));
                }
            }
            assertThat(input.read()).isEqualTo(-1);
        }
        assertThat(values).containsExactlyElementsOf(expected.subList(
                Math.toIntExact(position), Math.toIntExact(next.nextPosition())));
        return new CliPage(candidate, next.nextPosition());
    }

    private static List<Long> orderedRange(DatasetClient datasets, DatasetVersionStatus status,
            int start, int stop) throws Exception {
        var values = new ArrayList<Long>();
        var request = new DatasetRangeRequest(status, start, stop, List.of("id"));
        try (var cursor = datasets.openLogicalRange(request, Duration.ofSeconds(90))) {
            while (cursor.next()) {
                assertThat(cursor.ordinal()).isEqualTo(start + values.size());
                values.add((Long) cursor.value(0));
            }
        }
        assertThat(values).hasSize(stop - start);
        return values;
    }

    static Map<String, org.pangrova.protocol.v2.TaskAttemptId> completedAttempts(
            DataSource db, String job, String execution, Map<String, String> digests) throws Exception {
        var attempts = new HashMap<String, org.pangrova.protocol.v2.TaskAttemptId>();
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT report_bytes, report_sha256, stage_id, partition_id, attempt_id, state
                FROM artifact_build_pages WHERE tenant_id=? AND job_id=? ORDER BY stage_id, partition_id
                """)) {
            query.setString(1, ProcessSecurityAuthority.TENANT);
            query.setString(2, job);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    assertThat(rows.getString("state")).isEqualTo("SUCCEEDED");
                    assertThat(rows.getInt("attempt_id")).isZero();
                    byte[] bytes = rows.getBytes("report_bytes");
                    assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(rows.getString("report_sha256"));
                    var report = TaskReport.parseFrom(bytes);
                    assertThat(report.getReportOrigin()).isEqualTo(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE);
                    var attempt = report.getAttempt();
                    assertThat(attempt.getQueryOrJobId()).isEqualTo(execution);
                    assertThat(attempt.getStageId()).isEqualTo(rows.getInt("stage_id"));
                    assertThat(attempt.getPartitionId()).isEqualTo(rows.getInt("partition_id"));
                    assertThat(attempt.getAttemptId()).isZero();
                    assertThat(attempt.getFencingToken()).isPositive();
                    assertThat(attempts.put(attempt.getTaskId(), attempt)).isNull();
                    digests.put(attempt.getTaskId(), rows.getString("report_sha256"));
                }
            }
        }
        assertThat(attempts).isNotEmpty();
        return attempts;
    }

    private static void assertObservationState(DataSource db, Set<String> sources) throws Exception {
        long head = acceptedLanceVersion(db);
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT catalog_name, observation_tenant, state, version_token, format_table_uuid, table_id,
                       schema_name, table_name
                FROM table_control_registry r
                JOIN table_control_version_observation o USING (table_id, version_token)
                WHERE o.source='PERIODIC' AND (catalog_name, schema_name, table_name) IN
                    (('lake','db','docs'), ('ice_archive','db','docs'), ('lance_physical','default','records'))
                """); var rows = query.executeQuery()) {
            var catalogs = new ArrayList<String>();
            while (rows.next()) {
                catalogs.add(rows.getString(1) + "." + rows.getString(7) + "." + rows.getString(8));
                org.slf4j.LoggerFactory.getLogger(IndependentMixedPhysicalDatasetE2ETest.class)
                        .info("Periodic Dataset source={} tableId={} token={}",
                                rows.getString(1), rows.getString(6), rows.getString(4));
                assertThat(rows.getString(2)).isEqualTo(ProcessSecurityAuthority.TENANT);
                assertThat(rows.getString(3)).isEqualTo("ACTIVE");
                assertThat(rows.getString(4)).isNotBlank();
                if ("lance_physical".equals(rows.getString(1))) {
                    assertThat(rows.getString(4)).startsWith(rows.getString(5) + ":" + head + ":");
                }
            }
            assertThat(catalogs).containsExactlyInAnyOrderElementsOf(sources);
        }
    }

    private long publishWholeSource(IndependentLocalProcesses processes, DataSource db, String name, String connector,
            URI endpoint, StaticCredentialsProvider credentials) throws Exception {
        String configuration;
        if ("iceberg".equals(connector)) {
            String database;
            String schema;
            try (var connection = db.getConnection()) {
                database = connection.getMetaData().getURL().split("\\?", 2)[0];
                schema = connection.getSchema();
            }
            configuration = "'connector'='iceberg','type'='jdbc','uri'='" + database.replace("'", "''")
                    + "','jdbc.user'='pangrova','jdbc.password'='pangrova_test','jdbc.schema-version'='V1',"
                    + "'jdbc.currentSchema'='" + schema + "',";
        } else {
            configuration = "'connector'='paimon','metastore'='pangrova',";
        }
        String warehouse = "lake".equals(name) ? "warehouse" : name;
        processes.command("CREATE CATALOG " + name + " WITH (" + configuration + storage(warehouse, endpoint)
                + ")", FLIGHT);
        var deployed = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor(name).orElseThrow();
        var catalog = deployed.sourceDeclaration();
        if ("iceberg".equals(connector)) {
            var history = IcebergJdbcPublicationIntegrationTest.publishForSql(db, catalog,
                    ProcessSecurityAuthority.TENANT, ProcessSecurityAuthority.USER,
                    () -> new S3ObjectStoreAccessorProvider(credentials), drafts);
            assertThat(history.second()).isNotEqualTo(history.first());
            return history.first();
        }
        var history = PaimonIssuedWorkerIntegrationTest.publishForSql(db, catalog, ProcessSecurityAuthority.TENANT, drafts);
        assertThat(history.get(0).sdkRows(db)).containsExactly(7L);
        assertThat(history.get(1).sdkRows(db)).containsExactly(7L, 9L);
        return history.get(0).publication().snapshot();
    }

    private static long publishLanceSource(IndependentLocalProcesses processes, DataSource db, URI endpoint)
            throws Exception {
        processes.command("CREATE CATALOG lance_physical WITH ('connector'='lance',"
                + storage("lance", endpoint) + ")", FLIGHT);
        processes.command("CREATE SCHEMA IF NOT EXISTS lance_physical.default", FLIGHT);
        processes.command("CREATE TABLE " + PARTITION_SOURCE + " (id BIGINT)", FLIGHT);
        processes.command("INSERT INTO " + PARTITION_SOURCE + " VALUES (101), (102), (103)", FLIGHT);
        processes.command("INSERT INTO " + PARTITION_SOURCE + " VALUES (104), (105)", FLIGHT);
        long snapshot = acceptedLanceVersion(db);
        processes.command("INSERT INTO " + PARTITION_SOURCE + " VALUES (999)", FLIGHT);
        assertThat(acceptedLanceVersion(db)).isGreaterThan(snapshot);
        return snapshot;
    }

    static String storage(String prefix, URI endpoint) {
        return "'warehouse'='s3://fixture-bucket/" + prefix + "','native.storage.s3.endpoint'='" + endpoint
                + "','native.storage.s3.region'='us-east-1','native.storage.s3.path-style-access'='true',"
                + "'native.storage.s3.tls-enabled'='false','native.storage.s3.access-key'='minioadmin',"
                + "'native.storage.s3.secret-key'='minioadmin'";
    }

    static long acceptedLanceVersion(DataSource db) throws Exception {
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT visible_version FROM managed_source_heads
                WHERE catalog_name='lance_physical' AND schema_name='default' AND table_name='records'
                """); var rows = q.executeQuery()) {
            assertThat(rows.next()).isTrue();
            long version = rows.getLong(1);
            assertThat(version).isPositive();
            assertThat(rows.next()).isFalse();
            return version;
        }
    }

    private static void publishDataset(IndependentLocalProcesses processes, Map<String, String> snapshots)
            throws Exception {
        var sources = snapshots.containsKey(ARCHIVE)
                ? List.of(WHOLE_SOURCE, ARCHIVE, PARTITION_SOURCE) : List.of(WHOLE_SOURCE, PARTITION_SOURCE);
        String definition = JsonMapperFactory.shared().writeValueAsString(DatasetProducerConsistencyFixture.attest(Map.of(
                "source_snapshots", snapshots,
                "source_query", sources.stream().map(source -> "SELECT id FROM " + source)
                        .collect(java.util.stream.Collectors.joining(" UNION ALL ")),
                "schema", Map.of("id", "BIGINT"), "lineage", sources,
                "retention_until_epoch_ms", Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli(),
                "read_strategy", "SNAPSHOT")));
        processes.query("CREATE TRAINING DATASET " + DATASET + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION 1", FLIGHT);
    }

    private static String assertMetadata(IndependentDatasetSnapshotE2ETest.Api api, Map<String, String> snapshots)
            throws Exception {
        var metadata = api.get(API);
        assertThat(metadata.path("state").asText()).isEqualTo("PUBLISHED");
        assertThat(metadata.path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
        assertThat(metadata.path("physicalRead").isMissingNode()).isTrue();
        var sources = new HashMap<String, String>();
        metadata.path("sourceVersions").forEach(source ->
                sources.put(source.path("sourceId").asText(), source.path("snapshot").asText()));
        assertThat(sources).containsExactlyInAnyOrderEntriesOf(snapshots);
        String manifest = metadata.path("manifestSha256").asText();
        assertThat(manifest).matches("[0-9a-f]{64}");
        return manifest;
    }

    private static List<DatasetPhysicalSplitPlan.Checkpoint> discoverMembers(
            IndependentDatasetSnapshotE2ETest.Api api, String manifest) throws Exception {
        var request = JsonMapperFactory.shared().createObjectNode().put("manifestSha256", manifest)
                .putNull("after").put("limit", 1);
        var result = new ArrayList<DatasetPhysicalSplitPlan.Checkpoint>();
        for (int count = 0; count < MAX_MEMBERS; count++) {
            var page = api.json("POST", MEMBERS, request);
            assertThat(page.path("manifestSha256").asText()).isEqualTo(manifest);
            assertThat(page.path("checkpointTokens").size()).isOne();
            var cursor = DatasetPhysicalSplitPlan.Checkpoint.fromToken(page.path("checkpointTokens").get(0).asText());
            assertThat(cursor.confirmedPosition()).isEqualTo(-1);
            assertThat(cursor.planSha256()).isEqualTo(page.path("planSha256").asText());
            assertThat(result).doesNotContain(cursor);
            if (!result.isEmpty()) assertThat(cursor.planSha256()).isEqualTo(result.get(0).planSha256());
            result.add(cursor);
            if (page.path("nextMemberId").isNull()) {
                assertThat(result).hasSizeGreaterThanOrEqualTo(2);
                return List.copyOf(result);
            }
            assertThat(page.path("nextMemberId").asText()).isEqualTo(cursor.memberId());
            request.putObject("after").put("planSha256", cursor.planSha256()).put("lastMemberId", cursor.memberId());
        }
        throw new AssertionError("Fixture did not reach the final immutable physical member");
    }

    private static IndependentPhysicalDatasetE2ETest.ObservedPage read(IndependentLocalProcesses processes,
            IndependentDatasetSnapshotE2ETest.Api api, String manifest, DatasetPhysicalSplitPlan.Checkpoint cursor)
            throws Exception {
        return IndependentPhysicalDatasetE2ETest.readAndObservePage(
                processes, api, PAGE, manifest, cursor, 1, List.of("id"), true);
    }

    private static DataSplit observedSplit(List<ProcessWorkerHttpRelay> relays, String readId,
            Map<String, String> snapshots) throws Exception {
        var result = new ArrayList<DataSplit>();
        for (var relay : relays) {
            for (var transfer : relay.transfers()) {
                if (!transfer.isTaskSubmission()) continue;
                var task = transfer.submittedTask().taskRequest();
                if (!task.getAttempt().getQueryOrJobId().equals(readId)) continue;
                assertThat(transfer.response().get().statusCode()).isEqualTo(200);
                assertThat(task.getSplitsList()).singleElement().satisfies(split -> {
                    assertThat(snapshots).containsKey(split.getSourceId());
                    assertThat(split.getSourceSnapshot()).isEqualTo(snapshots.get(split.getSourceId()));
                    if (PARTITION_SOURCE.equals(split.getSourceId())) {
                        assertThat(split.getFileDetail().getScanPartition().hasExactReadReceipts()).isTrue();
                    } else {
                        assertThat(split.hasExactSourceRevision()).isTrue();
                    }
                    result.add(split);
                });
            }
        }
        assertThat(result).hasSize(1);
        return result.get(0);
    }

    private static List<Long> resume(IndependentLocalProcesses processes, IndependentDatasetSnapshotE2ETest.Api api,
            String manifest, Map<String, String> snapshots, Map<String, String> wholeCatalogs, List<Long> expected,
            List<DatasetPhysicalSplitPlan.Checkpoint> allocated, IndependentPhysicalDatasetE2ETest.ObservedPage first,
            DataSplit original, List<ProcessWorkerHttpRelay> relays) throws Exception {
        assertThat(discoverMembers(api, manifest)).isEqualTo(allocated);
        var replay = read(processes, api, manifest, allocated.get(0));
        assertThat(replay.checkpoint()).isEqualTo(first.checkpoint());
        assertThat(replay.ids()).isEqualTo(first.ids());
        var split = observedSplit(relays, replay.readId(), snapshots);
        assertThat(split.getSplitId()).isEqualTo(original.getSplitId());
        assertThat(split.getDataObjectId()).isEqualTo(original.getDataObjectId());
        var values = new ArrayList<>(replay.ids());
        var sourceRows = new HashMap<String, List<Long>>();
        sourceRows.computeIfAbsent(split.getConnectorId(), ignored -> new ArrayList<>()).addAll(replay.ids());
        for (int i = 0; i < allocated.size(); i++) {
            var cursor = i == 0 ? replay.checkpoint() : allocated.get(i);
            for (int pages = 0; !cursor.exhausted() && pages < MAX_PAGES_PER_MEMBER; pages++) {
                var observed = read(processes, api, manifest, cursor);
                cursor = observed.checkpoint();
                var admitted = observedSplit(relays, observed.readId(), snapshots);
                sourceRows.computeIfAbsent(admitted.getConnectorId(), ignored -> new ArrayList<>()).addAll(observed.ids());
                values.addAll(observed.ids());
            }
            assertThat(cursor.exhausted()).isTrue();
        }
        assertThat(values).containsExactlyInAnyOrderElementsOf(expected);
        var formats = new java.util.HashSet<>(wholeCatalogs.values());
        formats.add("lance");
        assertThat(sourceRows.keySet()).isEqualTo(formats);
        wholeCatalogs.values().forEach(format -> assertThat(sourceRows.get(format)).containsExactly(7L));
        assertThat(sourceRows.get("lance")).containsExactlyInAnyOrderElementsOf(LANCE_ROWS);
        return List.copyOf(values);
    }

    private static void assertSealed(DataSource db, String manifest, List<DatasetPhysicalSplitPlan.Checkpoint> members)
            throws Exception {
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT plan_sha256, logical_manifest_sha256, member_count FROM dataset_physical_split_manifests
                WHERE tenant_id=? AND catalog_name='spec_catalog' AND schema_name='default'
                    AND dataset_name='mixed_physical_dataset' AND version=1
                """)) {
            q.setString(1, ProcessSecurityAuthority.TENANT);
            try (var rows = q.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo(members.get(0).planSha256());
                assertThat(rows.getString(2)).isEqualTo(manifest);
                assertThat(rows.getInt(3)).isEqualTo(members.size());
                assertThat(rows.next()).isFalse();
            }
        }
    }
}
