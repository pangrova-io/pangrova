package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.jdbc.JdbcCatalog;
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
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergOriginalWriteReads;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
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
import java.util.OptionalLong;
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
    void issuedWritesMatchTheJdbcCatalogAndOriginalSdk(@TempDir Path reports) throws Exception {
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
            var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(minio);
            try {
                configure.accept(processes);
                processes.allowCatalog("lake", "db");
                if (fleet == Fleet.INDEX || fleet == Fleet.RTREE) processes.configureIcebergScalarArtifacts();
                if (mixed) processes.allowCatalog("keyed", "db");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                declareCatalog(processes, endpoint);
                var db = processes.metadataDataSource();
                var catalog = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake")
                        .orElseThrow().sourceDeclaration();
                try (var sdk = new JdbcCatalog(ignored -> new InMemoryFileIO(), null, true)) {
                    sdk.initialize("lake", catalog.properties());
                    sdk.createNamespace(Namespace.of("db"));
                }
                // Ordinary Iceberg DDL is available without the issued-write role. It cannot
                // mint the managed original write parent used by the new writer.
                var reads = new JdbcIcebergOriginalWriteReads(db);
                var ordinary = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "ordinary"));
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute(CREATE.replace("db.docs", "db.ordinary"));
                }
                var refusal = org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                        () -> reads.parent(catalog.deployment(), ordinary, OptionalLong.empty()));
                assertThat(refusal.getMessage()).contains("No original accepted Iceberg write parent");
                var icebergReport = Files.writeString(reports.resolve("ordinary-create.txt"), refusal.getMessage());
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
                var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
                processes.command(fleet == Fleet.REFRESH
                        ? CREATE.replace("id BIGINT", "id BIGINT, label VARCHAR") : CREATE, ResultProtocol.GRPC_TLS);
                var empty = reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent();
                assertThat(empty.initial()).isTrue();
                verifySdk(endpoint, catalog.properties(), empty);
                if (fleet == Fleet.RANGES || fleet == Fleet.SSD_RANGES) {
                    var random = new java.util.SplittableRandom(741);
                    var values = random.longs(960, 1L << 52, 1L << 61).boxed().toArray(Long[]::new);
                    try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                        sql.execute("INSERT INTO lake.db.docs VALUES " + java.util.Arrays.stream(values)
                                .map(id -> "(" + id + ")").collect(java.util.stream.Collectors.joining(",")));
                        var head = reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent();
                        var files = verifySdk(endpoint, catalog.properties(), head, values);
                        assertThat(files).hasSize(1);
                        java.util.Arrays.sort(values);
                        long snapshot = head.identity().snapshot();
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
                    var source = reads.parent(catalog.deployment(), key, OptionalLong.empty());
                    verifySdk(endpoint, catalog.properties(), source.parent(), ids);
                    var interrupted = IcebergCompactionCoordinatorCrash.beforePublication(
                            processes, source.controlTableId(), fleet == Fleet.FINAL_PAGE);
                    var run = interrupted.run();
                    assertThat(reads.parent(catalog.deployment(), key, OptionalLong.empty())).isEqualTo(source);
                    try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                        assertThat(compact(sql, 7, 2)).isEqualTo(run);
                        verifyCompaction(db, source.controlTableId(), run, 2);
                        verifySql(sql, "", ids);
                        verifySql(sql, " FOR VERSION AS OF " + source.parent().identity().snapshot(), ids);
                    }
                    var after = reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent();
                    assertThat(after.identity().sequence()).isEqualTo(source.parent().identity().sequence() + 1);
                    verifySdk(endpoint, catalog.properties(), after, ids);
                    IcebergCompactionCoordinatorCrash.verifyRetirement(processes, interrupted);
                    processes.restartStageCoordinatorKeepingWorkers(() -> {});
                    try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                        verifySql(sql, "", ids);
                        verifySql(sql, " FOR VERSION AS OF " + source.parent().identity().snapshot(), ids);
                        sql.execute("INSERT INTO lake.db.docs VALUES (23)");
                        verifySql(sql, "", 3L, 5L, 7L, 11L, 13L, 17L, 19L, 23L);
                        verifySql(sql, " FOR VERSION AS OF " + after.identity().snapshot(), ids);
                    }
                    verifySdk(endpoint, catalog.properties(),
                            reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent(),
                            3L, 5L, 7L, 11L, 13L, 17L, 19L, 23L);
                    return;
                }
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute(fleet == Fleet.REFRESH
                            ? "INSERT INTO lake.db.docs VALUES (7, 'entry-7'), (9, 'entry-9')"
                            : "INSERT INTO lake.db.docs VALUES (7), (9)");
                    var first = reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent();
                    assertThat(first.identity().sequence()).isEqualTo(1);
                    var firstFiles = verifySdk(endpoint, catalog.properties(), first, 7L, 9L);
                    if (fleet == Fleet.REFRESH) {
                        var refresh = IcebergScalarRefreshAssertions.build(
                                db, sql, endpoint, first.identity().snapshot(), firstFiles);
                        sql.execute("INSERT INTO lake.db.docs VALUES (11, 'entry-11')");
                        var nextQuery = sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow().queryId();
                        var next = reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent();
                        var files = verifySdk(endpoint, catalog.properties(), next, 7L, 9L, 11L);
                        var second = refresh.verify(sql, next.identity().snapshot(), files, 11);
                        var nextFile = committedAddedFile(firstFiles, files);
                        IcebergScalarRefreshAssertions.awaitColumnStatistics(
                                db, nextQuery, next.identity().snapshot(), nextFile, 11);
                        verifySql(sql, "", 7L, 9L, 11L);
                        verifySql(sql, " FOR VERSION AS OF " + first.identity().snapshot(), 7L, 9L);
                        sql.execute("INSERT INTO lake.db.docs VALUES (13, 'entry-13')");
                        var lastQuery = sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow().queryId();
                        var last = reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent();
                        var latest = verifySdk(endpoint, catalog.properties(), last, 7L, 9L, 11L, 13L);
                        second.verify(sql, last.identity().snapshot(), latest, 13);
                        var lastFile = committedAddedFile(files, latest);
                        assertThat(lastQuery).isNotEqualTo(nextQuery);
                        IcebergScalarRefreshAssertions.awaitColumnStatistics(
                                db, lastQuery, last.identity().snapshot(), lastFile, 13);
                        IcebergScalarRefreshAssertions.awaitColumnStatistics(
                                db, nextQuery, next.identity().snapshot(), nextFile, 11);
                        verifySql(sql, "", 7L, 9L, 11L, 13L);
                        verifySql(sql, " FOR VERSION AS OF " + next.identity().snapshot(), 7L, 9L, 11L);
                        return;
                    }
                    verifySql(sql, "", 7L, 9L);
                    // Both files span 8, so Iceberg min/max pushdown cannot account for the HASH skip.
                    boolean indexed = fleet == Fleet.INDEX;
                    sql.execute(indexed ? "INSERT INTO lake.db.docs VALUES (8), (11)"
                            : "INSERT INTO lake.db.docs VALUES (11)");
                    Long[] secondRows = indexed ? new Long[] {7L, 8L, 9L, 11L} : new Long[] {7L, 9L, 11L};
                    var second = reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent();
                    assertThat(second.identity().sequence()).isEqualTo(2);
                    if (fleet == Fleet.ICEBERG) {
                        verifyMetadata(sql, first.identity().snapshot(), second.identity().snapshot());
                    }
                    var secondFiles = verifySdk(endpoint, catalog.properties(), second, secondRows);
                    verifySql(sql, "", secondRows);
                    verifySql(sql, " FOR VERSION AS OF " + first.identity().snapshot(), 7L, 9L);
                    if (indexed) {
                        assertThat(secondFiles).hasSize(2);
                        var source = reads.parent(catalog.deployment(), key, OptionalLong.empty());
                        var pins = new IcebergScalarCompactionAssertions(db, sql);
                        var before = pins.build("idx_before", "HASH", second.identity().snapshot());
                        verifyIndexedRead(processes, sql, secondFiles.size(), 1);
                        var run = compact(sql, 2, 1);
                        verifyCompaction(db, source.controlTableId(), run, 1);
                        var after = reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent();
                        assertThat(after.identity().sequence()).isEqualTo(second.identity().sequence() + 1);
                        var compacted = pins.build("idx_after", "BLOOM_FILTER", after.identity().snapshot());
                        assertThat(compacted).isNotEqualTo(before);
                        pins.verify("idx_before", before, second.identity().snapshot());
                        pins.verify("idx_after", compacted, after.identity().snapshot());
                        verifySql(sql, "", secondRows);
                        verifySql(sql, " FOR VERSION AS OF " + second.identity().snapshot(), secondRows);
                        sql.execute("DROP INDEX idx_before ON lake.db.docs");
                        pins.verify("idx_after", compacted, after.identity().snapshot());
                        verifySql(sql, " FOR VERSION AS OF " + second.identity().snapshot(), secondRows);
                        var rewritten = verifySdk(endpoint, catalog.properties(), after, secondRows);
                        assertThat(rewritten).hasSize(1);
                        verifyIndexedRead(processes, sql, rewritten.size(), 0);
                        return;
                    }
                    sql.execute("INSERT OVERWRITE lake.db.docs VALUES (17), (19)");
                    var third = reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent();
                    assertThat(third.identity().sequence()).isEqualTo(3);
                    verifySdk(endpoint, catalog.properties(), third, 17L, 19L);
                    verifySql(sql, "", 17L, 19L);
                    verifySql(sql, " FOR VERSION AS OF " + second.identity().snapshot(), 7L, 9L, 11L);
                    for (long value = 20; value < 24; value++) {
                        sql.execute("INSERT INTO lake.db.docs VALUES (" + value + ")");
                    }
                    var selected = reads.parent(catalog.deployment(), key, OptionalLong.empty());
                    var before = selected.parent();
                    Long[] expected = {17L, 19L, 20L, 21L, 22L, 23L};
                    verifySdk(endpoint, catalog.properties(), before, expected);
                    verifySql(sql, "", expected);
                    var run = fleet == Fleet.CONCURRENT ? overlap(processes, sql) : compact(sql, 5, 1);
                    var after = reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent();
                    assertThat(after.identity().sequence()).isEqualTo(before.identity().sequence() + 1);
                    verifyCompaction(db, selected.controlTableId(), run, 1);
                    verifySdk(endpoint, catalog.properties(), after, expected);
                    verifySql(sql, "", expected);
                    verifySql(sql, " FOR VERSION AS OF " + before.identity().snapshot(), expected);
                    // A skipped rewrite returns no JDBC result set. Check the durable terminal separately.
                    assertThat(sql.execute("COMPACT lake.db.docs")).isFalse();
                    assertThat(sql.getResultSet()).isNull();
                    assertThat(reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent()).isEqualTo(after);
                    verifyNoRewrite(db, selected.controlTableId());
                    if (mixed) {
                        if (fleet == Fleet.SHARED) {
                            IndependentPaimonCompactionE2ETest.verifyRewrite(
                                    processes, "keyed", false, new CyclicBarrier(1));
                        }
                        verifySql(sql, "", expected);
                        assertThat(reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent())
                                .isEqualTo(after);
                    }
                    verifySdk(endpoint, catalog.properties(), after, expected);
                    if (fleet == Fleet.ICEBERG) {
                        // Six new files and the original rewrite form two groups (5 + 2).
                        for (long value = 24; value < 30; value++) {
                            sql.execute("INSERT INTO lake.db.docs VALUES (" + value + ")");
                        }
                        var source = reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent();
                        Long[] all = {17L, 19L, 20L, 21L, 22L, 23L, 24L, 25L, 26L, 27L, 28L, 29L};
                        verifySdk(endpoint, catalog.properties(), source, all);
                        var paged = compact(sql, 7, 2);
                        verifyCompaction(db, selected.controlTableId(), paged, 2);
                        var published = reads.parent(catalog.deployment(), key, OptionalLong.empty()).parent();
                        assertThat(published.identity().sequence()).isEqualTo(source.identity().sequence() + 1);
                        verifySdk(endpoint, catalog.properties(), published, all);
                        verifySql(sql, "", all);
                        verifySql(sql, " FOR VERSION AS OF " + source.identity().snapshot(), all);
                        verifySql(sql, " FOR VERSION AS OF " + after.identity().snapshot(), expected);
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
        var ready = new CyclicBarrier(2, () -> org.awaitility.Awaitility.await("setup queries retired")
                .atMost(10, TimeUnit.SECONDS).until(() -> {
                    try (var connection = processes.metadataDataSource().getConnection();
                            var query = connection.prepareStatement("""
                                    SELECT active_count FROM tenant_concurrency_slots WHERE tenant_id=?
                                    """)) {
                        query.setString(1, ProcessSecurityAuthority.TENANT);
                        try (var row = query.executeQuery()) {
                            return row.next() && row.getInt(1) == 0;
                        }
                    }
                }));
        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try {
            var peer = executor.submit(() -> IndependentPaimonCompactionE2ETest.verifyRewrite(
                    processes, "keyed", false, ready));
            ready.await(60, TimeUnit.SECONDS);
            var iceberg = compact(sql, 5, 1);
            var paimon = peer.get(120, TimeUnit.SECONDS);
            try (var connection = processes.metadataDataSource().getConnection();
                    var query = connection.prepareStatement("""
                            SELECT i.started_at, i.finished_at, p.started_at, p.finished_at
                            FROM table_control_maintenance_run i CROSS JOIN table_control_maintenance_run p
                            WHERE i.run_id=? AND p.run_id=? AND i.table_id<>p.table_id
                              AND i.state='SUCCEEDED' AND p.state='SUCCEEDED'
                              AND i.started_at<p.finished_at AND p.started_at<i.finished_at
                            """)) {
                query.setObject(1, iceberg);
                query.setObject(2, paimon);
                try (var row = query.executeQuery()) {
                    assertThat(row.next()).as("Both durable rewrite intervals must overlap").isTrue();
                    org.slf4j.LoggerFactory.getLogger(IndependentIcebergWriteE2ETest.class).info(
                            "Concurrent COMPACT iceberg={}..{} paimon={}..{}", row.getTimestamp(1),
                            row.getTimestamp(2), row.getTimestamp(3), row.getTimestamp(4));
                    assertThat(row.next()).isFalse();
                }
            }
            return iceberg;
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void verifyNoRewrite(javax.sql.DataSource db, java.util.UUID table) throws java.sql.SQLException {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT a.run_id, i.task_id FROM iceberg_compaction_admissions a
                  JOIN table_control_maintenance_run r ON r.run_id=a.run_id
                  LEFT JOIN compaction_group_worker_issuances i ON i.run_id=a.run_id
                 WHERE r.table_id=? AND r.state='SKIPPED'
                """)) {
            statement.setObject(1, table);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString("task_id")).isNull();
                org.slf4j.LoggerFactory.getLogger(IndependentIcebergWriteE2ETest.class).info(
                        "Iceberg COMPACT run={} skipped without issuance", rows.getString("run_id"));
                assertThat(rows.next()).isFalse();
            }
        }
    }

    static void verifyCompaction(javax.sql.DataSource db, java.util.UUID table, java.util.UUID run,
            int pages) throws java.sql.SQLException {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT a.run_id, i.task_id, i.worker_id, i.drained_at, r.state, p.page_ordinal, p.group_count,
                       p.settled_at, g.output_inventory_sha256, g.receipt_reference, g.group_ordinal
                  FROM iceberg_compaction_admissions a
                  JOIN table_control_maintenance_run r ON r.run_id=a.run_id
                  JOIN compaction_pages p ON p.run_id=a.run_id
                  LEFT JOIN compaction_group_attempts g ON g.run_id=p.run_id AND g.page_ordinal=p.page_ordinal
                  LEFT JOIN compaction_group_worker_issuances i ON i.run_id=g.run_id
                       AND i.page_ordinal=g.page_ordinal AND i.group_ordinal=g.group_ordinal
                 WHERE r.table_id=? AND a.run_id=? ORDER BY p.page_ordinal
                """)) {
            statement.setObject(1, table);
            statement.setObject(2, run);
            try (var rows = statement.executeQuery()) {
                var tasks = new java.util.HashSet<String>();
                for (int page = 0; page < pages; page++) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getObject("run_id", java.util.UUID.class)).isEqualTo(run);
                    assertThat(rows.getString("state")).isEqualTo("SUCCEEDED");
                    assertThat(rows.getLong("page_ordinal")).isEqualTo(page);
                    assertThat(rows.getLong("group_ordinal")).isEqualTo(page);
                    assertThat(rows.getInt("group_count")).isOne();
                    assertThat(rows.getObject("drained_at")).isNotNull();
                    assertThat(rows.getObject("settled_at")).isNotNull();
                    assertThat(rows.getString("receipt_reference")).isNotBlank();
                    assertThat(rows.getString("output_inventory_sha256")).matches("[0-9a-f]{64}");
                    assertThat(tasks.add(rows.getString("task_id"))).isTrue();
                    org.slf4j.LoggerFactory.getLogger(IndependentIcebergWriteE2ETest.class).info(
                            "Iceberg COMPACT run={} task={} worker={} page={} output={}", run,
                            rows.getString("task_id"), rows.getString("worker_id"), page,
                            rows.getString("output_inventory_sha256"));
                }
                assertThat(rows.next()).isFalse();
            }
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
    private static Map<String, Long> verifySdk(URI endpoint, Map<String, String> properties,
            IcebergOriginalWriteParent head, Long... expected) throws Exception {
        try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("minioadmin", "minioadmin"))).build();
             var io = new InMemoryFileIO();
             var sdk = new JdbcCatalog(ignored -> io, null, true)) {
            var root = URI.create(head.identity().tableRoot());
            assertThat(root.getHost()).isEqualTo(BUCKET);
            var prefix = root.getPath().substring(1) + "/";
            var listing = objects.listObjectsV2Paginator(r -> r.bucket(BUCKET).prefix(prefix).maxKeys(64));
            int objectsRead = 0;
            for (var item : listing.contents()) {
                assertThat(++objectsRead).isLessThanOrEqualTo(128);
                assertThat(item.size()).isLessThan(1024L * 1024);
                var uri = "s3://" + BUCKET + "/" + item.key();
                var file = objects.getObjectAsBytes(r -> r.bucket(BUCKET).key(item.key()));
                if (uri.equals(head.metadata().uri())) {
                    assertThat(file.response().versionId()).isEqualTo(head.metadata().revision().versionId());
                    assertThat(Sha256Digests.sha256Hex(file.asByteArray())).isEqualTo(head.metadata().sha256());
                }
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
            sdk.initialize("lake", properties);
            var table = sdk.loadTable(TableIdentifier.of("db", "docs"));
            var metadata = ((HasTableOperations) table).operations().current();
            assertThat(metadata.metadataFileLocation()).isEqualTo(head.metadata().uri());
            assertThat(metadata.lastSequenceNumber()).isEqualTo(head.identity().sequence());
            org.slf4j.LoggerFactory.getLogger(IndependentIcebergWriteE2ETest.class).info(
                    "Iceberg SDK snapshot={} membership={} metadata={}", head.identity().snapshot(),
                    head.identity().membershipDigest(), head.metadata().sha256());
            if (head.initial()) {
                assertThat(metadata.currentSnapshot()).isNull();
                assertThat(expected).isEmpty();
                return Map.of();
            }
            assertThat(metadata.currentSnapshot().snapshotId()).isEqualTo(head.identity().snapshot());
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
        var db = processes.metadataDataSource();
        String database;
        String schema;
        try (var connection = db.getConnection()) {
            database = connection.getMetaData().getURL().split("\\?", 2)[0];
            schema = connection.getSchema();
        }
        processes.command("CREATE CATALOG " + catalog + " WITH ('connector'='iceberg','type'='jdbc',"
                + "'uri'='" + database.replace("'", "''") + "','jdbc.user'='pangrova',"
                + "'jdbc.password'='pangrova_test','jdbc.schema-version'='V1',"
                + "'jdbc.currentSchema'='" + schema + "','warehouse'='s3://fixture-bucket/" + prefix + "',"
                + "'native.storage.s3.endpoint'='" + endpoint + "','native.storage.s3.region'='us-east-1',"
                + "'native.storage.s3.path-style-access'='true','native.storage.s3.tls-enabled'='false',"
                + "'native.storage.s3.access-key'='minioadmin','native.storage.s3.secret-key'='minioadmin')",
                ResultProtocol.GRPC_TLS);
    }
}
