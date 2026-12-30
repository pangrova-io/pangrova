package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.data.Record;
import org.pangrova.server.coordinator.bootstrap.MetaMaintenanceObservation;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.client.http.QueryProfileSnapshot;
import org.pangrova.client.jdbc.PangrovaStatement;
import org.pangrova.client.jdbc.exception.PangrovaSQLException;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.server.coordinator.bootstrap.SdkCompactionFixtureManifest;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

@E2ETest
@Tag("native-runtime-owner")
class IndependentIcebergWriteE2ETest extends ContainerTestBase {
    private static final String BUCKET = "fixture-bucket";
    private static final String CREATE = "CREATE TABLE lake.db.docs (id BIGINT) WITH ('format-version'='2')";

    @Test
    void issuedWritesMatchMetaAndOriginalSdk(@TempDir Path reports) throws Exception {
        verifyInstalledFormats(reports, Fleet.ICEBERG);
    }

    @Test
    void successorPublishesBothSettledPagesAfterCoordinatorLoss(@TempDir Path reports) throws Exception {
        verifyInstalledFormats(reports, Fleet.RECOVERY);
    }

    @Test
    void successorSettlesOnlyTheDrainedFinalPageAfterCoordinatorLoss(@TempDir Path reports) throws Exception {
        verifyInstalledFormats(reports, Fleet.FINAL_PAGE);
    }

    @Test
    void exactParquetRangesAreReusedWithAnIndependentAdmissionOnEveryScan(@TempDir Path reports)
            throws Exception {
        verifyInstalledFormats(reports, Fleet.RANGES);
    }

    @Test
    void exactParquetCheckpointSurvivesWorkerRestartAndRequiresFreshAdmission(@TempDir Path reports)
            throws Exception {
        verifyInstalledFormats(reports, Fleet.SSD_RANGES, IndependentLocalProcesses::enableExactParquetCheckpoints);
    }

    @Test
    void scalarIndexReusesExactBaseMappingsAfterAnAppend(@TempDir Path reports) throws Exception {
        verifyInstalledFormats(reports, Fleet.REFRESH, IndependentLocalProcesses::enableIcebergScalarRefresh);
    }

    @Test
    void scalarIndexesRetainIndependentPublicationsAcrossCompaction(@TempDir Path reports) throws Exception {
        verifyInstalledFormats(reports, Fleet.INDEX);
    }

    @Test
    void spatialIndexReopensExactS3LeavesWithoutLosingMixedBoundaryRows(@TempDir Path reports) throws Exception {
        verifyInstalledFormats(reports, Fleet.RTREE);
    }

    @Test
    void sharedListenerAdmitsBothRewritesOnTheSameWorkerProcesses(@TempDir Path reports) throws Exception {
        verifyInstalledFormats(reports, Fleet.SHARED);
    }

    @Test
    void overlappingRewritesUseSeparateOriginalRunsAndOneListener(@TempDir Path reports) throws Exception {
        verifyInstalledFormats(reports, Fleet.CONCURRENT);
    }

    @Test
    void lostSecondPageDispatchReplaysOnlyTheOriginalIssuance(@TempDir Path reports) throws Exception {
        var left = new AtomicReference<URI>();
        var right = new AtomicReference<URI>();
        var lost = new AtomicReference<ProcessWorkerHttpRelay.Transfer>();
        try (var first = new ProcessWorkerHttpRelay(left::get);
             var second = new ProcessWorkerHttpRelay(right::get)) {
            first.disconnectBeforeDelivery(transfer -> dropSecondPage(transfer, lost));
            second.disconnectBeforeDelivery(transfer -> dropSecondPage(transfer, lost));
            verifyInstalledFormats(reports, Fleet.ICEBERG, processes ->
                    processes.reports().mapWorkerHttpPorts(worker -> {
                        boolean primary = worker.workerId().equals("local-worker-1");
                        (primary ? left : right).set(URI.create("http://" + worker.httpHost() + ":" + worker.httpPort()));
                        return (primary ? first : second).port();
                    }));
            var original = lost.get();
            assertThat(original).isNotNull();
            assertThat(original.response().get()).isNull();
            var task = original.submittedTask().taskRequest();
            var observed = new ArrayList<ProcessWorkerHttpRelay.Transfer>();
            for (var relay : java.util.List.of(first, second)) {
                assertThat(relay.forwardingFailures()).isEmpty();
                for (var transfer : relay.transfers()) {
                    if (!transfer.isTaskSubmission()) continue;
                    var request = transfer.submittedTask().taskRequest();
                    if (!request.hasCompactionStage() || request.getCompactionStage().getPageOrdinal() != 1) continue;
                    assertThat(relay.transfers()).contains(original);
                    assertThat(request.toByteArray()).isEqualTo(task.toByteArray());
                    observed.add(transfer);
                }
            }
            assertThat(observed).hasSize(2);
            assertThat(observed.get(0)).isSameAs(original);
            assertThat(observed.get(1).response().get().statusCode()).isEqualTo(200);
            org.slf4j.LoggerFactory.getLogger(IndependentIcebergWriteE2ETest.class).info(
                    "Iceberg replay run={} task={} page=1 request={}", task.getAttempt().getQueryOrJobId(),
                    task.getAttempt().getTaskId(), Sha256Digests.sha256Hex(task.toByteArray()));
        }
    }

    private static boolean dropSecondPage(ProcessWorkerHttpRelay.Transfer transfer,
            AtomicReference<ProcessWorkerHttpRelay.Transfer> lost) {
        if (!transfer.isTaskSubmission() || lost.get() != null) return false;
        try {
            var request = transfer.submittedTask().taskRequest();
            return request.hasCompactionStage() && request.getCompactionStage().getPageOrdinal() == 1
                    && lost.compareAndSet(null, transfer);
        } catch (java.io.IOException malformed) {
            throw new java.io.UncheckedIOException(malformed);
        }
    }

    private enum Fleet { ICEBERG, SHARED, CONCURRENT, RECOVERY, FINAL_PAGE, INDEX, REFRESH, RANGES, SSD_RANGES, RTREE }

    private static void verifyInstalledFormats(Path reports, Fleet fleet) throws Exception {
        verifyInstalledFormats(reports, fleet, ignored -> { });
    }

    private static void verifyInstalledFormats(Path reports, Fleet fleet,
            java.util.function.Consumer<IndependentLocalProcesses> configure) throws Exception {
        boolean mixed = fleet == Fleet.SHARED || fleet == Fleet.CONCURRENT;
        try (var minio = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = fleet==Fleet.RTREE ? IndependentIndexCommitScope.startRetainedMinio(minio)
                    : IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(minio);
            try {
                configure.accept(processes);
                processes.allowCatalog("lake", "db");
                if (fleet == Fleet.INDEX || fleet == Fleet.RTREE) processes.configureIcebergScalarArtifacts();
                if (mixed) {
                    processes.allowCatalog("keyed", "db");
                    processes.enablePaimonMinio();
                }
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                declareCatalog(processes, endpoint);
                processes.command("CREATE SCHEMA lake.db", ResultProtocol.GRPC_TLS);
                Path icebergReport;
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute(CREATE.replace("db.docs", "db.ordinary"));
                    var refusal = org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                            () -> sql.execute("INSERT INTO lake.db.ordinary VALUES (1)"));
                    assertThat(refusal.getMessage()).containsIgnoringCase("Iceberg");
                    icebergReport = Files.writeString(reports.resolve("ordinary-create.txt"), refusal.getMessage());
                }
                if (mixed) {
                    IndependentPaimonDatasetSnapshotE2ETest.declarePaimonCatalog(processes, endpoint, "keyed", "pk");
                    var paimonReport = IndependentPaimonCompactionE2ETest.unqualifiedCreate(processes, reports, "keyed");
                    processes.enrollSdkCompaction(Map.of(
                            SdkCompactionFixtureManifest.ICEBERG, new IndependentLocalProcesses.SdkCatalog(
                                    "lake", icebergReport),
                            SdkCompactionFixtureManifest.PAIMON, new IndependentLocalProcesses.SdkCatalog(
                                    "keyed", paimonReport)));
                } else {
                    processes.enrollIcebergWrites("lake", icebergReport);
                }
                if (fleet == Fleet.RTREE) {
                    try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                            .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                                    AwsBasicCredentials.create("minioadmin", "minioadmin"))).build()) {
                        RemoteRTreeQualification.verify(processes, org.pangrova.common.enums.StorageType.S3,
                                revisions -> {
                                    for (var revision : revisions) {
                                        var written = objects.putObject(request -> request.bucket(BUCKET)
                                                        .key(revision.objectKey()),
                                                software.amazon.awssdk.core.sync.RequestBody.fromBytes(new byte[]{1}));
                                        assertThat(written.versionId()).isNotBlank().isNotEqualTo(revision.versionId());
                                    }
                                }, null);
                    }
                    return;
                }
                processes.command(fleet == Fleet.REFRESH
                        ? CREATE.replace("id BIGINT", "id BIGINT, label VARCHAR") : CREATE, ResultProtocol.GRPC_TLS);
                var empty = head(processes);
                assertThat(empty.snapshot()).isEqualTo(-1);
                verifySdk(endpoint, empty);
                if (fleet == Fleet.RANGES || fleet == Fleet.SSD_RANGES) {
                    var random = new java.util.SplittableRandom(741);
                    var values = random.longs(960, 1L << 52, 1L << 61).boxed().toArray(Long[]::new);
                    try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                        sql.execute("INSERT INTO lake.db.docs VALUES " + java.util.Arrays.stream(values)
                                .map(id -> "(" + id + ")").collect(java.util.stream.Collectors.joining(",")));
                        var head = head(processes);
                        var files = verifySdk(endpoint, head, values);
                        assertThat(files).hasSize(1);
                        java.util.Arrays.sort(values);
                        long snapshot = head.snapshot();
                        if (fleet == Fleet.SSD_RANGES) {
                            // The single original file must return to the same logical Worker.
                            processes.stopAndRestartFirstWorker(() -> verifyRestartedReads(processes, snapshot, values));
                        } else {
                            verifyWarmReads(processes, sql, snapshot, values);
                        }
                    }
                    return;
                }
                if (fleet == Fleet.RECOVERY || fleet == Fleet.FINAL_PAGE) {
                    Long[] ids = {3L, 5L, 7L, 11L, 13L, 17L, 19L};
                    try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                        for (long id : ids) sql.execute("INSERT INTO lake.db.docs VALUES (" + id + ")");
                    }
                    var source = head(processes);
                    verifySdk(endpoint, source, ids);
                    var interrupted = IcebergCompactionCoordinatorCrash.beforePublication(
                            processes, source.table(), fleet == Fleet.FINAL_PAGE);
                    var run = interrupted.run();
                    assertThat(head(processes)).isEqualTo(source);
                    try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                        assertThat(compact(sql, 7, 2)).isEqualTo(run);
                        verifyCompaction(processes, source.table(), run, 2);
                        verifySql(sql, "", ids);
                        verifySql(sql, " FOR VERSION AS OF " + source.snapshot(), ids);
                    }
                    var after = head(processes);
                    assertThat(after.revision()).isEqualTo(source.revision() + 1);
                    verifySdk(endpoint, after, ids);
                    IcebergCompactionCoordinatorCrash.verifyRetirement(processes, interrupted);
                    processes.restartStageCoordinatorKeepingWorkers(() -> {});
                    try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                        verifySql(sql, "", ids);
                        verifySql(sql, " FOR VERSION AS OF " + source.snapshot(), ids);
                        sql.execute("INSERT INTO lake.db.docs VALUES (23)");
                        verifySql(sql, "", 3L, 5L, 7L, 11L, 13L, 17L, 19L, 23L);
                        verifySql(sql, " FOR VERSION AS OF " + after.snapshot(), ids);
                    }
                    verifySdk(endpoint,
                            head(processes),
                            3L, 5L, 7L, 11L, 13L, 17L, 19L, 23L);
                    return;
                }
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute(fleet == Fleet.REFRESH
                            ? "INSERT INTO lake.db.docs VALUES (7, 'entry-7'), (9, 'entry-9')"
                            : "INSERT INTO lake.db.docs VALUES (7), (9)");
                    var first = head(processes);
                    assertThat(first.revision()).isEqualTo(empty.revision() + 1);
                    var firstFiles = verifySdk(endpoint, first, 7L, 9L);
                    if (fleet == Fleet.REFRESH) {
                        var refresh = IcebergScalarRefreshAssertions.build(
                                processes, sql, endpoint, first.snapshot(), firstFiles);
                        sql.execute("INSERT INTO lake.db.docs VALUES (11, 'entry-11')");
                        var nextQuery = sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow().queryId();
                        var next = head(processes);
                        var files = verifySdk(endpoint, next, 7L, 9L, 11L);
                        var second = refresh.verify(sql, next.snapshot(), files, 11);
                        var nextFile = committedAddedFile(firstFiles, files);
                        IcebergScalarRefreshAssertions.awaitColumnStatistics(
                                processes, nextQuery, next.snapshot(), nextFile, 11);
                        verifySql(sql, "", 7L, 9L, 11L);
                        verifySql(sql, " FOR VERSION AS OF " + first.snapshot(), 7L, 9L);
                        sql.execute("INSERT INTO lake.db.docs VALUES (13, 'entry-13')");
                        var lastQuery = sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow().queryId();
                        var last = head(processes);
                        var latest = verifySdk(endpoint, last, 7L, 9L, 11L, 13L);
                        second.verify(sql, last.snapshot(), latest, 13);
                        var lastFile = committedAddedFile(files, latest);
                        assertThat(lastQuery).isNotEqualTo(nextQuery);
                        IcebergScalarRefreshAssertions.awaitColumnStatistics(
                                processes, lastQuery, last.snapshot(), lastFile, 13);
                        IcebergScalarRefreshAssertions.awaitColumnStatistics(
                                processes, nextQuery, next.snapshot(), nextFile, 11);
                        verifySql(sql, "", 7L, 9L, 11L, 13L);
                        verifySql(sql, " FOR VERSION AS OF " + next.snapshot(), 7L, 9L, 11L);
                        return;
                    }
                    verifySql(sql, "", 7L, 9L);
                    // Both files span 8, so Iceberg min/max pushdown cannot account for the HASH skip.
                    boolean indexed = fleet == Fleet.INDEX;
                    sql.execute(indexed ? "INSERT INTO lake.db.docs VALUES (8), (11)"
                            : "INSERT INTO lake.db.docs VALUES (11)");
                    Long[] secondRows = indexed ? new Long[] {7L, 8L, 9L, 11L} : new Long[] {7L, 9L, 11L};
                    var second = head(processes);
                    assertThat(second.revision()).isEqualTo(first.revision() + 1);
                    if (fleet == Fleet.ICEBERG) {
                        verifyMetadata(sql, first.snapshot(), second.snapshot());
                    }
                    var secondFiles = verifySdk(endpoint, second, secondRows);
                    verifySql(sql, "", secondRows);
                    verifySql(sql, " FOR VERSION AS OF " + first.snapshot(), 7L, 9L);
                    if (indexed) {
                        assertThat(secondFiles).hasSize(2);
                        var source = head(processes);
                        var pins = new IcebergScalarCompactionAssertions(processes, sql);
                        var before = pins.build("idx_before", "HASH", second.snapshot());
                        verifyIndexedRead(processes, sql, secondFiles.size(), 1);
                        var run = compact(sql, 2, 1);
                        verifyCompaction(processes, source.table(), run, 1);
                        var after = head(processes);
                        assertThat(after.revision()).isEqualTo(second.revision() + 1);
                        var compacted = pins.build("idx_after", "BLOOM_FILTER", after.snapshot());
                        assertThat(compacted).isNotEqualTo(before);
                        pins.verify("idx_before", before, second.snapshot());
                        pins.verify("idx_after", compacted, after.snapshot());
                        verifySql(sql, "", secondRows);
                        verifySql(sql, " FOR VERSION AS OF " + second.snapshot(), secondRows);
                        sql.execute("DROP INDEX idx_before ON lake.db.docs");
                        pins.verify("idx_after", compacted, after.snapshot());
                        verifySql(sql, " FOR VERSION AS OF " + second.snapshot(), secondRows);
                        var rewritten = verifySdk(endpoint, after, secondRows);
                        assertThat(rewritten).hasSize(1);
                        verifyIndexedRead(processes, sql, rewritten.size(), 0);
                        return;
                    }
                    sql.execute("INSERT OVERWRITE lake.db.docs VALUES (17), (19)");
                    var third = head(processes);
                    assertThat(third.revision()).isEqualTo(second.revision() + 1);
                    verifySdk(endpoint, third, 17L, 19L);
                    verifySql(sql, "", 17L, 19L);
                    verifySql(sql, " FOR VERSION AS OF " + second.snapshot(), 7L, 9L, 11L);
                    for (long value = 20; value < 24; value++) {
                        sql.execute("INSERT INTO lake.db.docs VALUES (" + value + ")");
                    }
                    var selected = head(processes);
                    var before = selected;
                    Long[] expected = {17L, 19L, 20L, 21L, 22L, 23L};
                    verifySdk(endpoint, before, expected);
                    verifySql(sql, "", expected);
                    var run = fleet == Fleet.CONCURRENT ? overlap(processes, sql) : compact(sql, 5, 1);
                    var after = head(processes);
                    assertThat(after.revision()).isEqualTo(before.revision() + 1);
                    verifyCompaction(processes, selected.table(), run, 1);
                    verifySdk(endpoint, after, expected);
                    verifySql(sql, "", expected);
                    verifySql(sql, " FOR VERSION AS OF " + before.snapshot(), expected);
                    // A skipped rewrite returns no JDBC result set. Check the durable terminal separately.
                    assertThat(sql.execute("COMPACT lake.db.docs")).isFalse();
                    assertThat(sql.getResultSet()).isNull();
                    assertThat(head(processes)).isEqualTo(after);
                    verifyNoRewrite(processes, selected.table());
                    if (mixed) {
                        if (fleet == Fleet.SHARED) {
                            IndependentPaimonCompactionE2ETest.verifyRewrite(
                                    processes, "keyed", false, new CyclicBarrier(1));
                        }
                        verifySql(sql, "", expected);
                        assertThat(head(processes))
                                .isEqualTo(after);
                    }
                    verifySdk(endpoint, after, expected);
                    if (fleet == Fleet.ICEBERG) {
                        // Six new files and the original rewrite form two groups (5 + 2).
                        for (long value = 24; value < 30; value++) {
                            sql.execute("INSERT INTO lake.db.docs VALUES (" + value + ")");
                        }
                        var source = head(processes);
                        Long[] all = {17L, 19L, 20L, 21L, 22L, 23L, 24L, 25L, 26L, 27L, 28L, 29L};
                        verifySdk(endpoint, source, all);
                        var paged = compact(sql, 7, 2);
                        verifyCompaction(processes, selected.table(), paged, 2);
                        var published = head(processes);
                        assertThat(published.revision()).isEqualTo(source.revision() + 1);
                        verifySdk(endpoint, published, all);
                        verifySql(sql, "", all);
                        verifySql(sql, " FOR VERSION AS OF " + source.snapshot(), all);
                        verifySql(sql, " FOR VERSION AS OF " + after.snapshot(), expected);
                    }
                }
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Iceberg write diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    static java.util.UUID compact(java.sql.Statement sql, int inputs, int outputs)
            throws java.sql.SQLException {
        java.util.UUID run;
        try (var receipt = sql.executeQuery("COMPACT lake.db.docs")) {
            assertThat(receipt.next()).isTrue();
            run = java.util.UUID.fromString(receipt.getString("task_id"));
            assertThat(receipt.getLong("files_compacted")).isEqualTo(inputs);
            assertThat(receipt.getLong("files_produced")).isEqualTo(outputs);
            assertThat(receipt.next()).isFalse();
        }
        return run;
    }

    private static java.util.UUID overlap(IndependentLocalProcesses processes, java.sql.Statement sql)
            throws Exception {
        // JDBC can finish reading the setup rows before the distributed query retires.
        // Release both clients together only when both original tenant slots are free.
        var authority = processes.stageAuthority();
        var ready = new CyclicBarrier(2, () -> org.awaitility.Awaitility.await("setup queries retired")
                .atMost(10, TimeUnit.SECONDS).until(() -> authority.meta().active(authority.coordinator()) == 0));
        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try {
            var peer = executor.submit(() -> IndependentPaimonCompactionE2ETest.verifyRewrite(
                    processes, "keyed", false, ready));
            ready.await(60, TimeUnit.SECONDS);
            var iceberg = compact(sql, 5, 1);
            var paimon = peer.get(120, TimeUnit.SECONDS);
            var left = MetaMaintenanceObservation.compact(
                    authority.meta().maintenance(authority.coordinator(), iceberg, false), iceberg);
            var right = MetaMaintenanceObservation.compact(
                    authority.meta().maintenance(authority.coordinator(), paimon, false), paimon);
            assertThat(left.tableId()).isNotEqualTo(right.tableId());
            assertThat(left.state().name()).isEqualTo("SUCCEEDED");
            assertThat(right.state().name()).isEqualTo("SUCCEEDED");
            assertThat(left.startedAt()).isBefore(right.finishedAt());
            assertThat(right.startedAt()).isBefore(left.finishedAt());
            return iceberg;
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
        }
    }

    static ProcessMetaAuthority.IcebergHead head(IndependentLocalProcesses processes) throws Exception {
        var authority = processes.stageAuthority();
        var selected = authority.meta().iceberg(authority.coordinator(), "lake", "db", "docs");
        assertThat(selected.deployment()).isEqualTo(processes.sourceDeclaration("lake").deployment());
        assertThat(selected.revision()).isPositive();
        assertThat(selected.digest()).matches("[0-9a-f]{64}");
        return selected;
    }

    private static void verifyNoRewrite(IndependentLocalProcesses processes, java.util.UUID table) throws Exception {
        var authority = processes.stageAuthority();
        var run = MetaMaintenanceObservation.latestCompact(
                authority.meta().maintenance(authority.coordinator(), table, true), table);
        var result = MetaMaintenanceObservation.compact(
                authority.meta().maintenance(authority.coordinator(), run, false), table, run);
        assertThat(result.state().name()).isEqualTo("SKIPPED");
        assertThat(result.isWorkerCompaction()).isFalse();
    }

    static void verifyCompaction(IndependentLocalProcesses processes, java.util.UUID table, java.util.UUID run,
            int pages) throws Exception {
        var authority = processes.stageAuthority();
        var result = MetaMaintenanceObservation.compact(
                authority.meta().maintenance(authority.coordinator(), run, false), table, run);
        assertThat(result.state().name()).isEqualTo("SUCCEEDED");
        assertThat(result.isWorkerCompaction()).isTrue();
        var tasks = new java.util.HashSet<String>();
        long epoch = Long.parseLong(result.details().get("lease_epoch"));
        ProcessCompactionPage previous = null;
        for (int ordinal = 0; ordinal < pages; ordinal++) {
            var page = authority.meta().settled(authority.coordinator(), table, run, epoch, ordinal);
            if (previous != null) {
                assertThat(previous.plan().next().orElseThrow()).isEqualTo(page.plan().cursor());
            }
            assertThat(page.groups()).hasSize(1);
            var group = page.groups().get(0);
            assertThat(tasks.add(group.task())).isTrue();
            assertThat(group.receipt().outputFiles()).isOne();
            assertThat(group.receipt().outputBytes()).isPositive();
            assertThat(page.plan().next().isPresent()).isEqualTo(ordinal + 1 < pages);
            previous = page;
        }
    }

    private static QueryProfileSnapshot scanProfile(IndependentLocalProcesses processes, java.sql.Statement sql,
            long snapshot, Long[] expected) throws Exception {
        var client = sql.getConnection().unwrap(org.pangrova.client.jdbc.PangrovaConnection.class);
        verifySql(sql, " FOR VERSION AS OF " + snapshot, expected);
        var query = sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow().queryId();
        org.awaitility.Awaitility.await().atMost(30, TimeUnit.SECONDS)
                .until(() -> Boolean.TRUE.equals(processes.status(query).drained()));
        var profile = client.queryDiagnostics().profile(query,
                org.pangrova.client.http.enums.QueryProfileSource.CURRENT_COORDINATOR);
        assertThat(profile.queryId()).isEqualTo(query);
        assertThat(profile.success()).isTrue();
        return profile;
    }

    private record OriginalRead(String worker, long requested, long returned, long payloadCalls,
            long metadataCalls, long fill, long hit) {}

    private static OriginalRead originalRead(QueryProfileSnapshot profile) {
        var measured = new ArrayList<OriginalRead>();
        for (var attempt : profile.taskAttempts()) {
            if (!(attempt.get("nativeObjectReads") instanceof Map<?, ?> reads)) continue;
            long fill = ((Number) reads.get("parquetRangeFillBytes")).longValue();
            long hit = ((Number) reads.get("parquetRangeHitBytes")).longValue();
            if (fill + hit == 0) continue;
            assertThat(((Number) reads.get("failedCalls")).longValue()).isZero();
            measured.add(new OriginalRead((String) attempt.get("workerId"),
                    ((Number) reads.get("requestedBytes")).longValue(),
                    ((Number) reads.get("returnedBytes")).longValue(),
                    ((Number) reads.get("payloadCalls")).longValue(),
                    ((Number) reads.get("metadataCalls")).longValue(), fill, hit));
        }
        assertThat(measured).as("one original file in %s", profile.queryId()).hasSize(1);
        return measured.get(0);
    }

    private static void verifyRestartedReads(IndependentLocalProcesses processes, long snapshot, Long[] expected)
            throws Exception {
        QueryProfileSnapshot before;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            before = scanProfile(processes, sql, snapshot, expected);
        }
        var cold = originalRead(before);
        assertThat(cold.fill()).isGreaterThanOrEqualTo(4096);
        assertThat(cold.returned()).isGreaterThanOrEqualTo(cold.fill());
        assertThat(cold.requested()).isGreaterThanOrEqualTo(cold.fill() + cold.hit());
        long initialPid = processes.pid(cold.worker());
        var root = processes.dataPageDirectory(cold.worker());
        var directory = Files.readAttributes(root, BasicFileAttributes.class).fileKey();
        assertThat(directory).isNotNull();
        processes.restartWorker(cold.worker());
        long nextPid = processes.pid(cold.worker());
        assertThat(nextPid).isNotEqualTo(initialPid);
        assertThat(Files.readAttributes(root, BasicFileAttributes.class).fileKey()).isEqualTo(directory);
        assertThat(Files.size(root.resolve("pages-0"))).isPositive();
        assertThat(Files.size(root.resolve("pages-0.cpt"))).isPositive();

        // No intervening scan or warm-up on the new process. Check the first
        // admitted query against the same sorted rows and immutable snapshot.
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            var after = scanProfile(processes, sql, snapshot, expected);
            assertThat(after.queryId()).isNotEqualTo(before.queryId());
            var restored = originalRead(after);
            assertThat(restored.worker()).isEqualTo(cold.worker());
            assertThat(restored.fill()).isZero();
            assertThat(restored.hit()).isEqualTo(cold.fill() + cold.hit());
            assertThat(restored.requested()).isEqualTo(cold.requested());
            assertThat(restored.returned()).isEqualTo(cold.returned() - cold.fill());
            assertThat(restored.payloadCalls()).isLessThan(cold.payloadCalls());
            assertThat(restored.metadataCalls()).isGreaterThan(cold.metadataCalls());
            org.slf4j.LoggerFactory.getLogger(IndependentIcebergWriteE2ETest.class).info(
                    "Iceberg SSD snapshot={} worker={} pids={}/{} queries={}/{} fill={} restored={} checks={}",
                    snapshot, cold.worker(), initialPid, nextPid, before.queryId(), after.queryId(),
                    cold.fill(), restored.hit(), restored.metadataCalls());

            processes.revokeTenantMembership();
            var denied = org.junit.jupiter.api.Assertions.assertThrows(PangrovaSQLException.class,
                    () -> verifySql(sql, " FOR VERSION AS OF " + snapshot, expected));
            assertThat(denied.errorCode()).isEqualTo(PangrovaErrorCode.ACCESS_DENIED.getCode());
            assertThat(sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission()).isEmpty();
            assertThat(processes.activeTenantReservations()).isZero();
        }
    }

    private static void verifyWarmReads(IndependentLocalProcesses processes, java.sql.Statement sql,
            long snapshot, Long[] expected) throws Exception {
        var filled = new java.util.HashSet<String>();
        long reused = 0;
        // With two physical Workers and one immutable file, at least one scan revisits a Worker.
        for (int pass = 0; pass < 3; pass++) {
            var profile = scanProfile(processes, sql, snapshot, expected);
            var query = profile.queryId();
            var cold = new java.util.HashSet<String>();
            for (var attempt : profile.taskAttempts()) {
                if (!(attempt.get("nativeObjectReads") instanceof Map<?, ?> reads)) continue;
                var worker = (String) attempt.get("workerId");
                long fill = ((Number) reads.get("parquetRangeFillBytes")).longValue();
                long hit = ((Number) reads.get("parquetRangeHitBytes")).longValue();
                if (fill + hit == 0) continue;
                assertThat(((Number) reads.get("requestedBytes")).longValue()).isGreaterThanOrEqualTo(fill + hit);
                assertThat(((Number) reads.get("returnedBytes")).longValue()).isGreaterThanOrEqualTo(fill);
                if (fill > 0) cold.add(worker);
                if (hit > 0 && filled.contains(worker)) {
                    assertThat(((Number) reads.get("metadataCalls")).longValue()).isPositive();
                    reused += hit;
                }
                org.slf4j.LoggerFactory.getLogger(IndependentIcebergWriteE2ETest.class).info(
                        "Iceberg profile query={} snapshot={} worker={} fill={} hit={}",
                        query, snapshot, worker, fill, hit);
            }
            filled.addAll(cold);
        }
        assertThat(filled).isNotEmpty();
        assertThat(reused).isGreaterThanOrEqualTo(4096);
    }

    private static void verifyMetadata(java.sql.Statement sql, long first, long second) throws Exception {
        for (String suffix : java.util.List.of("$snapshots", "$history")) {
            try (var rows = sql.executeQuery("SELECT snapshot_id FROM lake.db.docs" + suffix)) {
                var ids = new java.util.ArrayList<Long>();
                while (rows.next()) ids.add(rows.getLong(1));
                assertThat(ids).containsExactlyInAnyOrder(first, second);
            }
        }
        try (var rows = sql.executeQuery("SELECT snapshot_id FROM lake.db.docs$refs WHERE name = 'main'")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(second);
            assertThat(rows.next()).isFalse();
        }
    }

    private static void verifyIndexedRead(IndependentLocalProcesses processes, java.sql.Statement sql,
            int files, int skipped) throws Exception {
        try (var rows = sql.executeQuery("SELECT id FROM lake.db.docs WHERE id=8")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(8L);
            assertThat(rows.next()).isFalse();
        }
        var query = sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow().queryId();
        ScalarIndexReadAssertions.requireCounts(processes, query, files, skipped);
    }

    private static String committedAddedFile(Map<String, Long> before, Map<String, Long> after) {
        assertThat(after.keySet()).containsAll(before.keySet());
        var added = after.keySet().stream().filter(path -> !before.containsKey(path)).toList();
        assertThat(added).hasSize(1);
        assertThat(after.get(added.get(0))).isEqualTo(1L);
        return added.get(0);
    }

    private static void verifySql(java.sql.Statement sql, String version, Long... expected) throws Exception {
        var actual = new ArrayList<Long>();
        try (var rows = sql.executeQuery("SELECT id FROM lake.db.docs" + version + " ORDER BY id")) {
            while (rows.next()) actual.add(rows.getLong(1));
        }
        assertThat(actual).containsExactly(expected);
    }

    // Read this bounded fixture directly from MinIO, without the engine's connector or file service.
    private static Map<String, Long> verifySdk(URI endpoint,
            ProcessMetaAuthority.IcebergHead head, Long... expected) throws Exception {
        try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("minioadmin", "minioadmin"))).build();
             var io = new InMemoryFileIO()) {
            var root = URI.create(head.root());
            assertThat(root.getHost()).isEqualTo(BUCKET);
            var members = new java.util.LinkedHashSet<>(head.members());
            members.add(head.metadata());
            assertThat(members.size()).isLessThanOrEqualTo(128);
            for (var member : members) {
                var entry = member.revision();
                var uri = member.uri();
                assertThat(uri).startsWith(head.root() + "/");
                assertThat(entry.sizeBytes()).isLessThan(1024L * 1024);
                var file = objects.getObjectAsBytes(r -> r.bucket(BUCKET).key(entry.objectKey())
                        .versionId(entry.versionId()));
                assertThat(file.response().versionId()).isEqualTo(entry.versionId());
                assertThat(Sha256Digests.sha256Hex(file.asByteArray())).isEqualTo(member.sha256());
                // Iceberg's in-memory files are shared across instances. Reopen
                // prior immutable objects and compare them with the fresh MinIO read.
                if (io.fileExists(uri)) {
                    try (var prior = io.newInputFile(uri).newStream()) {
                        assertThat(prior.readAllBytes()).isEqualTo(file.asByteArray());
                    }
                } else {
                    try (var out = io.newOutputFile(uri).create()) {
                        out.write(file.asByteArray());
                    }
                }
            }
            var metadata = TableMetadataParser.read(io, head.metadata().uri());
            assertThat(metadata.uuid()).isEqualTo(head.table().toString());
            assertThat(metadata.location()).isEqualTo(head.root());
            assertThat(metadata.metadataFileLocation()).isEqualTo(head.metadata().uri());
            var table = new BaseTable(new StaticTableOperations(metadata, io), "lake.db.docs");
            if (head.snapshot() == -1) {
                assertThat(metadata.lastSequenceNumber()).isZero();
                assertThat(metadata.currentSnapshot()).isNull();
                assertThat(expected).isEmpty();
                return Map.of();
            }
            assertThat(metadata.currentSnapshot().snapshotId()).isEqualTo(head.snapshot());
            assertThat(metadata.lastSequenceNumber()).isEqualTo(metadata.currentSnapshot().sequenceNumber());
            assertThat(head.members()).isNotEmpty();
            var found = new ArrayList<Long>();
            var files = new java.util.HashMap<String, Long>();
            try (var tasks = table.newScan().planFiles()) {
                for (var task : tasks) {
                    assertThat(files.put(task.file().location(), task.file().recordCount())).isNull();
                    assertThat(task.deletes()).isEmpty();
                    try (var records = Parquet.read(io.newInputFile(task.file().location()))
                            .project(table.schema())
                            .createReaderFunc(schema -> GenericParquetReaders.buildReader(table.schema(), schema))
                            .<Record>build()) {
                        for (var row : records) {
                            var id = (Long) row.getField("id");
                            found.add(id);
                            if (table.schema().findField("label") != null) {
                                assertThat(row.getField("label").toString()).isEqualTo("entry-" + id);
                            }
                        }
                    }
                }
            }
            assertThat(found).containsExactlyInAnyOrder(expected);
            return Map.copyOf(files);
        }
    }

    private static void declareCatalog(IndependentLocalProcesses processes, URI endpoint) throws Exception {
        declareCatalog(processes, endpoint, "lake", "warehouse");
    }

    static void declareCatalog(IndependentLocalProcesses processes, URI endpoint, String catalog,
            String prefix) throws Exception {
        processes.command("CREATE CATALOG " + catalog + " WITH ('connector'='iceberg','type'='meta',"
                + IndependentMixedPhysicalDatasetE2ETest.storage(prefix, endpoint) + ")", ResultProtocol.GRPC_TLS);
    }
}
