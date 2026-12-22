package org.pangrova.testing.integration.catalog;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.orc.GenericOrcWriter;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.orc.ORC;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.parquet.ParquetSchemaUtil;
import org.apache.iceberg.parquet.ParquetUtil;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionPublicationMetrics;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;
import org.pangrova.connector.iceberg.write.IcebergCompactionDataStage;
import org.pangrova.connector.iceberg.write.IcebergCompactionGroupCodec;
import org.pangrova.coordinator.query.statement.CompactionPlanPreparation;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunAdmission;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.persistence.workflow.postgresql.maintenance.JdbcCompactionWorkerAuthority;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import org.postgresql.ds.PGSimpleDataSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual ordinary SDK/HTTP Worker/PG qualification, not production retained storage or Native installation. */
@Isolated
class IcebergIndependentCompactionWireTest {
    private static final long MIB = IcebergIndependentCompactionWorker.MIB;
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));
    private static final TableIdentifier ID = TableIdentifier.of("compact_db", "independent_items");
    private static final SecurityContext ACTOR = SecurityContext.newBuilder()
            .setTenantId("tenant").setPrincipal("alice").build();
    private static final CompactionPlan.Budget BUDGET =
            new CompactionPlan.Budget(1, 65_536, 2, 4 * MIB, 4 * MIB, 1, 4 * MIB);

    @TempDir Path directory;

    @Test
    @Timeout(180)
    void independentOfficialIcebergWorkerSettlesOriginalPagesBeforeAtomicPublication() throws Exception {
        exercise(MigratedPostgres.create(), directory);
    }

    @Test
    @Timeout(180)
    void independentOfficialIcebergWorkerUsesTheOriginalOrcOutputPolicy() throws Exception {
        exercise(MigratedPostgres.create(), directory, FileFormat.ORC);
    }

    @Test
    @Timeout(180)
    void independentOfficialIcebergWorkerCompactsPreviouslyWrittenOrcFiles() throws Exception {
        exercise(MigratedPostgres.create(), directory, FileFormat.ORC, InputCohort.ROWS,
                List.of(FileFormat.ORC, FileFormat.ORC, FileFormat.ORC, FileFormat.ORC));
    }

    @Test
    @Timeout(180)
    void independentOfficialIcebergWorkerCompactsMixedPlainFileFormats() throws Exception {
        exercise(MigratedPostgres.create(), directory, FileFormat.ORC, InputCohort.ROWS,
                List.of(FileFormat.PARQUET, FileFormat.ORC, FileFormat.ORC, FileFormat.PARQUET));
    }

    @Test
    @Timeout(180)
    void independentOfficialS3SdkWorkerSettlesOriginalPagesBeforeAtomicPublication() throws Exception {
        exerciseS3(MigratedPostgres.create(), directory);
    }

    @Test
    @Timeout(180)
    void independentOfficialS3SdkWorkerCompactsMixedFormatsIntoOrc() throws Exception {
        exerciseS3Orc(MigratedPostgres.create(), directory);
    }

    static void exerciseS3Orc(DataSource db, Path directory) throws Exception {
        exerciseS3(db, directory, FileFormat.ORC,
                List.of(FileFormat.PARQUET, FileFormat.ORC, FileFormat.ORC, FileFormat.PARQUET));
    }

    static void exerciseS3(DataSource db, Path directory) throws Exception {
        exerciseS3(db, directory, FileFormat.PARQUET, Collections.nCopies(4, FileFormat.PARQUET));
    }

    private static void exerciseS3(DataSource db, Path directory, FileFormat output, List<FileFormat> inputs)
            throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture -> {
            fixture.wire().allowOrdinaryCurrentReads("warehouse/compact_db/independent_items/");
            var properties = storageProperties(db, fixture.wire().endpoint(), "s3", "us-west-1");
            var catalog = declareCatalog(db, properties);
            Path trust = directory.resolve("s3-worker-trust.jks");
            fixture.wire().writeTrustStore(trust, "test-fixture".toCharArray());
            exercise(db, output, InputCohort.ROWS, inputs, catalog,
                    () -> IcebergIndependentCompactionWorker.scopedCatalog(properties),
                    location -> IcebergIndependentCompactionWorker.startScoped(directory.resolve("worker"),
                            properties, trust, location, catalog));
            assertThat(fixture.wire().requests().stream().filter(request ->
                    request.path().contains("/warehouse/compact_db/independent_items/data/")))
                    .isNotEmpty().allSatisfy(request ->
                            assertThat(request.authorization()).startsWith("AWS4-HMAC-SHA256 "));
        });
    }

    @Test
    @Timeout(180)
    void independentOfficialOssV1SdkWorkerSettlesOriginalPagesBeforeAtomicPublication() throws Exception {
        exerciseOss(MigratedPostgres.create(), directory);
    }

    @Test
    @Timeout(180)
    void independentOfficialOssV1SdkWorkerCompactsMixedFormatsIntoOrc() throws Exception {
        exerciseOssOrc(MigratedPostgres.create(), directory);
    }

    static void exerciseOssOrc(DataSource db, Path directory) throws Exception {
        exerciseOss(db, directory, FileFormat.ORC,
                List.of(FileFormat.PARQUET, FileFormat.ORC, FileFormat.ORC, FileFormat.PARQUET));
    }

    static void exerciseOss(DataSource db, Path directory) throws Exception {
        exerciseOss(db, directory, FileFormat.PARQUET, Collections.nCopies(4, FileFormat.PARQUET));
    }

    private static void exerciseOss(DataSource db, Path directory, FileFormat output, List<FileFormat> inputs)
            throws Exception {
        IcebergOrdinaryOssV1WireFixture.exercise(directory,
                "/fixture-bucket/warehouse/compact_db/independent_items/", fixture -> {
                    var properties = storageProperties(db, fixture.endpoint(), "oss", "cn-hangzhou");
                    var catalog = declareCatalog(db, properties);
                    Path trust = directory.resolve("ordinary-oss-v1-trust.jks");
                    exercise(db, output, InputCohort.ROWS, inputs, catalog,
                            () -> IcebergIndependentCompactionWorker.scopedCatalog(properties),
                            location -> IcebergIndependentCompactionWorker.startScoped(directory.resolve("worker"),
                                    properties, trust, location, catalog));
                    assertThat(fixture.requests()).isNotEmpty().allSatisfy(request ->
                            assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256"));
                    assertThat(fixture.requests().stream().filter(request ->
                            request.path().contains("/warehouse/compact_db/independent_items/data/")))
                            .extracting(IcebergOrdinaryOssV1WireFixture.Request::method).contains("PUT", "GET");
                });
    }

    static void exercise(DataSource db, Path directory) throws Exception {
        exercise(db, directory, FileFormat.PARQUET);
    }

    @Test
    @Timeout(180)
    void independentOfficialIcebergWorkerPublishesAZeroRowOriginalGroup() throws Exception {
        exercise(MigratedPostgres.create(), directory, FileFormat.PARQUET, InputCohort.EMPTY_ONLY);
    }

    @Test
    @Timeout(180)
    void independentOfficialIcebergWorkerConservesRowsAcrossMixedAndEmptyGroups() throws Exception {
        exercise(MigratedPostgres.create(), directory, FileFormat.ORC, InputCohort.MIXED);
    }

    enum InputCohort {
        ROWS(true, false), EMPTY_ONLY(false, true), MIXED(true, true);

        private final boolean rows;
        private final boolean empty;

        InputCohort(boolean rows, boolean empty) {
            this.rows = rows;
            this.empty = empty;
        }

        int inputFiles() { return (rows ? 4 : 0) + (empty ? 2 : 0); }
        int outputFiles() { return rows ? 2 : 0; }
        int pages() { return (rows ? 2 : 0) + (empty ? 1 : 0); }
        List<Long> visibleRows() { return rows ? List.of(1L, 2L, 3L, 4L) : List.of(); }

        CompactionMaintenance.Publication publication(boolean replay) {
            return new CompactionMaintenance.Publication(inputFiles(), outputFiles(), replay);
        }
    }

    static void exercise(DataSource db, Path directory, FileFormat outputFormat) throws Exception {
        exercise(db, directory, outputFormat, InputCohort.ROWS);
    }

    static void exercise(DataSource db, Path directory, FileFormat outputFormat, InputCohort cohort)
            throws Exception {
        exercise(db, directory, outputFormat, cohort,
                Collections.nCopies(cohort.rows ? 4 : 0, FileFormat.PARQUET));
    }

    static void exercise(DataSource db, Path directory, FileFormat outputFormat, InputCohort cohort,
            List<FileFormat> rowFileFormats) throws Exception {
        var warehouse = Files.createDirectory(directory.resolve("warehouse"));
        var catalog = declareCatalog(db, Map.of("warehouse", warehouse.toUri().toString(),
                "catalog-type", "hadoop"));
        exercise(db, outputFormat, cohort, rowFileFormats, catalog,
                () -> IcebergIndependentCompactionWorker.localCatalog(warehouse),
                location -> IcebergIndependentCompactionWorker.start(directory.resolve("worker"),
                        warehouse, location, catalog));
    }

    @FunctionalInterface
    private interface WorkerStarter {
        IcebergIndependentCompactionWorker start(String location) throws Exception;
    }

    private static void exercise(DataSource db, FileFormat outputFormat, InputCohort cohort,
            List<FileFormat> rowFileFormats, CatalogExecutionBinding catalog,
            Supplier<IcebergIndependentCompactionWorker.FixtureCatalog> openCatalog, WorkerStarter workerStarter)
            throws Exception {
        try (var owner = openCatalog.get()) {
            var sdk = owner.catalog();
            ((SupportsNamespaces) sdk).createNamespace(Namespace.of("compact_db"));
            var table = sdk.createTable(ID, SCHEMA, PartitionSpec.builderFor(SCHEMA).identity("name").build(),
                    Map.of("format-version", "2", TableProperties.DEFAULT_FILE_FORMAT,
                            outputFormat.name().toLowerCase(Locale.ROOT), TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
                            Long.toString(IcebergIndependentCompactionWorker.TARGET_BYTES)));
            if (cohort.rows) {
                writeFile(table, "blue", 1, rowFileFormats.get(0));
                writeFile(table, "blue", 2, rowFileFormats.get(1));
                writeFile(table, "red", 3, rowFileFormats.get(2));
                writeFile(table, "red", 4, rowFileFormats.get(3));
            }
            if (cohort.empty) {
                writeEmptyFile(table);
                writeEmptyFile(table);
            }
            var metadata = ((HasTableOperations) table).operations().current();
            long originalSnapshot = metadata.currentSnapshot().snapshotId();
            var identity = IcebergTableIdentity.of(metadata);
            var version = IcebergTableIdentity.currentVersion(metadata).token();
            var runId = UUID.randomUUID();
            var tableId = UUID.randomUUID();
            var anchors = new JdbcExecutionAnchorStore(db);
            var leases = new JdbcDistributedLease(db);
            var deadline = Instant.now().plus(Duration.ofMinutes(5));
            var lease = leases.tryAcquire("table-maintenance:" + tableId, "leader", Duration.ofMinutes(5))
                    .orElseThrow();
            var anchor = anchors.tryAcquireQuery(runId.toString(), "leader", "coordinator-incarnation",
                    Duration.ofMinutes(5), ACTOR.getTenantId()).orElseThrow().anchor();
            var run = new ConnectorMaintenanceRun(tableId, runId, lease.holderId(), lease.epoch(), version);
            var admission = WorkerCompactionRunAdmission.capture(BUDGET, deadline, catalog, identity,
                    ID.namespace().toString(), ID.name(), anchor, ACTOR);
            var original = new TableMaintenanceRun(runId, tableId, MaintenanceOperation.COMPACT, "MANUAL",
                    MaintenanceRunState.RUNNING, version, "", admission.details(ACTOR.getTenantId(), lease),
                    ACTOR.getPrincipal(), Instant.now(), null);
            var store = new JdbcTableControlMaintenanceStore(db);
            store.createRun(original);

            var plan = maintenance(sdk, run).plan(run, identity, BUDGET, () -> {});
            assertConfiguredPlanIdentity(sdk, table, plan, outputFormat);
            prepare(db, sdk, plan, cohort.pages());
            var completed = new ArrayList<CompactionPageAuthority.State>();
            try (var worker = workerStarter.start(table.location())) {
                register(db, worker.endpoint());
                var cursor = CompactionPlanPage.Cursor.start(plan);
                while (true) {
                    var page = new JdbcCompactionPageAuthority(db).planPreparation(plan).orElseThrow().page(cursor);
                    assertThat(page.groups()).hasSize(1);
                    assertThat(page.groups().get(0).workingSetBytes()).isEqualTo(4 * MIB);
                    var settled = executePage(db, worker, anchor, catalog, page, deadline,
                            plannedRows(table, originalSnapshot, page.groups().get(0)));
                    completed.add(settled);
                    table.refresh();
                    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(originalSnapshot);
                    if (page.next().isEmpty()) break;
                    cursor = page.next().orElseThrow();
                }
            }
            assertThat(completed).hasSize(cohort.pages());
            // A separate SDK catalog and fresh persistence objects consume only the
            // original settled Worker receipts. The actual Worker JVM has exited.
            try (var successorOwner = openCatalog.get()) {
                var successor = successorOwner.catalog();
                var reopened = successor.loadTable(ID);
                var pages = new JdbcCompactionPageAuthority(db);
                var replay = new org.pangrova.coordinator.query.statement.CompactionSettlementReplay(plan);
                for (var settled : completed) {
                    var persisted = pages.load(settled.issued().page().cursor()).orElseThrow();
                    assertThat(persisted).isEqualTo(settled);
                    replay.append(persisted);
                }
                var source = replay.seal(pages).open(() -> {});
                var publication = maintenance(successor, run).publish(plan, source, () -> {});
                assertThat(publication).isEqualTo(cohort.publication(false));
                assertThat(maintenance(successor, run).publish(plan, source, () -> {}).alreadyPublished()).isTrue();
                // An ordinary later table policy update does not erase an already accepted REPLACE.
                reopened.updateProperties().set(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
                        Long.toString(8 * MIB)).commit();
                assertThat(maintenance(successor, run).publish(plan, source, () -> {}))
                        .isEqualTo(cohort.publication(true));
                reopened.updateProperties().set(TableProperties.DEFAULT_FILE_FORMAT,
                        alternate(outputFormat).name().toLowerCase(Locale.ROOT)).commit();
                assertThat(maintenance(successor, run).publish(plan, source, () -> {}))
                        .isEqualTo(cohort.publication(true));
                reopened.updateSpec().addField("id").commit();
                assertThat(maintenance(successor, run).publish(plan, source, () -> {}))
                        .isEqualTo(cohort.publication(true));
                assertPublishedOutput(reopened, originalSnapshot, outputFormat, cohort, rowFileFormats);
                var after = IcebergTableIdentity.currentVersion(((HasTableOperations) reopened)
                        .operations().current()).token();
                var history = new TableControlMaintenanceService(store);
                var terminal = history.finishRun(original, MaintenanceRunState.SUCCEEDED, after,
                        CompactionPublicationMetrics.acknowledged(publication).details());
                assertThat(history.confirmedTerminal(original)).contains(terminal);
            }
            assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
            assertThat(anchors.isQueryRetired(runId.toString())).isTrue();
            assertThat(leases.release(lease.leaseKey(), lease.holderId(), lease.epoch())).isTrue();
        }
    }

    private static void assertPublishedOutput(Table table, long originalSnapshot, FileFormat outputFormat,
            InputCohort cohort, List<FileFormat> rowFileFormats) throws IOException {
        table.refresh();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(originalSnapshot);
        try (var rows = IcebergGenerics.read(table).build()) {
            assertThat(rows).extracting(row -> row.getField("id"))
                    .containsExactlyInAnyOrderElementsOf(cohort.visibleRows());
        }
        try (var oldRows = IcebergGenerics.read(table).useSnapshot(originalSnapshot).build()) {
            assertThat(oldRows).extracting(row -> row.getField("id"))
                    .containsExactlyInAnyOrderElementsOf(cohort.visibleRows());
        }
        try (var old = table.newScan().useSnapshot(originalSnapshot).planFiles();
             var current = table.newScan().planFiles()) {
            var originalFormats = new ArrayList<>(rowFileFormats);
            if (cohort.empty) originalFormats.addAll(List.of(FileFormat.PARQUET, FileFormat.PARQUET));
            assertThat(old).hasSize(cohort.inputFiles()).extracting(task -> task.file().format())
                    .containsExactlyInAnyOrderElementsOf(originalFormats);
            assertThat(current).hasSize(cohort.outputFiles()).allMatch(task -> task.file().format() == outputFormat);
        }
    }

    private static void assertConfiguredPlanIdentity(Catalog sdk, Table table, CompactionPlan plan,
            FileFormat outputFormat) {
        // A new ordinary plan with another target has a different policy identity
        // even if its data snapshot has not changed.
        table.updateProperties().set(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, Long.toString(MIB)).commit();
        var smallerTarget = maintenance(sdk, plan.run()).plan(plan.run(), plan.table(), BUDGET, () -> {});
        assertThat(smallerTarget.source()).isEqualTo(plan.source());
        assertThat(smallerTarget.fingerprint()).isNotEqualTo(plan.fingerprint());
        table.updateProperties().set(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
                Long.toString(IcebergIndependentCompactionWorker.TARGET_BYTES)).commit();
        assertThat(maintenance(sdk, plan.run()).plan(plan.run(), plan.table(), BUDGET, () -> {})).isEqualTo(plan);
        // Metadata-only writer policy changes cannot reinterpret original pages.
        table.updateProperties().set(TableProperties.DEFAULT_FILE_FORMAT,
                alternate(outputFormat).name().toLowerCase(Locale.ROOT)).commit();
        var changed = maintenance(sdk, plan.run()).plan(plan.run(), plan.table(), BUDGET, () -> {});
        assertThat(changed.source()).isEqualTo(plan.source());
        assertThat(changed.fingerprint()).isNotEqualTo(plan.fingerprint());
        table.updateProperties().set(TableProperties.DEFAULT_FILE_FORMAT,
                outputFormat.name().toLowerCase(Locale.ROOT)).commit();
        assertThat(maintenance(sdk, plan.run()).plan(plan.run(), plan.table(), BUDGET, () -> {})).isEqualTo(plan);
        if (outputFormat == FileFormat.ORC) {
            String prior = table.properties().get(TableProperties.ORC_COMPRESSION);
            String alternateCodec = "snappy".equals(prior) ? "zlib" : "snappy";
            table.updateProperties().set(TableProperties.ORC_COMPRESSION, alternateCodec).commit();
            var codecPolicy = maintenance(sdk, plan.run()).plan(plan.run(), plan.table(), BUDGET, () -> {});
            assertThat(codecPolicy.source()).isEqualTo(plan.source());
            assertThat(codecPolicy.fingerprint()).isNotEqualTo(plan.fingerprint());
            var restore = table.updateProperties();
            if (prior == null) restore.remove(TableProperties.ORC_COMPRESSION);
            else restore.set(TableProperties.ORC_COMPRESSION, prior);
            restore.commit();
            assertThat(maintenance(sdk, plan.run()).plan(plan.run(), plan.table(), BUDGET, () -> {})).isEqualTo(plan);
        }
    }

    private static FileFormat alternate(FileFormat outputFormat) {
        return outputFormat == FileFormat.PARQUET ? FileFormat.ORC : FileFormat.PARQUET;
    }

    private static void prepare(DataSource db, Catalog sdk, CompactionPlan plan, int expectedPages) {
        var authority = new JdbcCompactionPageAuthority(db);
        var start = CompactionPlanPage.Cursor.start(plan);
        try (var preparation = new CompactionPlanPreparation(plan, maintenance(sdk, plan.run()), authority)) {
            int visits = 0;
            while (preparation.prepareVisit(start, 1, Duration.ofSeconds(30), () -> {})) {
                visits++;
                assertThat(authority.load(start)).isEmpty();
            }
            assertThat(visits).isEqualTo(expectedPages);
        }
        assertThat(authority.planPreparation(plan).orElseThrow().sealed()).isTrue();
    }

    private static CompactionPageAuthority.State executePage(DataSource db,
            IcebergIndependentCompactionWorker worker, ExecutionAnchor anchor, CatalogExecutionBinding catalog,
            CompactionPlanPage page, Instant deadline, long expectedRows) throws Exception {
        var physical = new JdbcCompactionPageAuthority(db);
        var issued = physical.issue(page).issued();
        var attempt = issued.attempts().get(0);
        var work = new CompactionStageCodec.Work(catalog, ID.namespace().toString(), ID.name(),
                page.cursor().ordinal(), attempt);
        var request = taskRequest(work, worker.endpoint(), anchor, deadline);
        worker.preflight(request);
        var seal = CanonicalTaskAdmissionSeals.create(request);
        var event = new TaskStateEvent(new JournalEventContext(attempt.attemptId(), System.currentTimeMillis(),
                anchor.ownerId()), anchor.executionId(), request.getAttempt().getTaskId(),
                IcebergIndependentCompactionWorker.WORKER, "SCHEDULED", 0, 0,
                new TaskIssuance("127.0.0.1", worker.endpoint().port(), anchor.ownerIncarnation(),
                        anchor.fencingToken(), seal.toByteArray(), null, null,
                        new TaskIssuance.DrainIdentity(
                                Sha256Digests.sha256Hex(seal.getAttempt().toByteArray()), false)));
        var authority = new JdbcCompactionWorkerAuthority(db);
        assertThat(authority.enroll(event, request.toByteArray())).isTrue();
        var report = worker.stage(request);
        var receipt = CompactionStageCodec.requireStageReport(request, report);
        if (expectedRows == 0) {
            assertThat(receipt.outputFiles()).isZero();
            assertThat(receipt.outputBytes()).isZero();
            assertThat(receipt.receiptReference()).isEqualTo("[]");
        } else {
            assertThat(receipt.outputFiles()).isOne();
            assertThat(receipt.outputBytes()).isPositive();
        }
        assertThat(report.getExecutionDrainState())
                .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_UNSPECIFIED);
        assertThat(physical.load(page.cursor()).orElseThrow().settled()).isEmpty();

        byte[] drained = worker.drain(request);
        var drain = CanonicalExecutionDrainReports.decode(drained, request.getAttempt());
        assertThat(drain.getExecutionDrainState())
                .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
        var output = new TaskStateEvent.CompactionOutput(attempt.attemptId(), receipt.outputInventorySha256(),
                receipt.receiptReference(), receipt.outputFiles(), receipt.outputBytes(), report.toByteArray());
        var terminal = new TaskStateEvent(new JournalEventContext(UUID.randomUUID(), System.currentTimeMillis(),
                anchor.ownerId()), event.queryId(), event.taskId(), event.workerId(), "FINISHED", 0, 1,
                null, new TaskStateEvent.ReportAuthority(anchor.ownerIncarnation(), anchor.fencingToken(), output));
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 50, 20, 24, 50_000))) {
            journal.appendTaskEventSync(terminal);
            journal.retainJoinedTaskDrain(event.queryId(), event.taskId(), anchor.ownerIncarnation(),
                    anchor.fencingToken(), Sha256Digests.sha256Hex(request.getAttempt().toByteArray()), drained);
        }
        var state = new JdbcCompactionPageAuthority(db).settleAfterDrains(issued, List.of(receipt));
        assertThat(state.settled()).contains(List.of(receipt));
        assertThat(authority.original(attempt.plan().run().runId(), page.cursor().ordinal(), attempt.group().ordinal(),
                attempt.attemptId()).orElseThrow().drained()).isTrue();
        return state;
    }

    private static long plannedRows(Table table, long snapshot, CompactionPlan.Group group) throws IOException {
        var limits = new IcebergCompactionDataStage.Limits(
                BUDGET.maxInputFilesPerGroup(), BUDGET.maxInputBytesPerGroup(),
                BUDGET.maxOutputFilesPerGroup(), BUDGET.maxOutputBytesPerGroup(),
                IcebergIndependentCompactionWorker.TARGET_BYTES);
        return IcebergCompactionGroupCodec.decode(table, snapshot, Base64.getDecoder().decode(group.inputReference()),
                group.inputInventorySha256(), limits).stream().mapToLong(task -> task.file().recordCount()).sum();
    }

    private static TaskRequest taskRequest(CompactionStageCodec.Work work, IcebergIndependentCompactionWorker.Endpoint worker,
            ExecutionAnchor anchor, Instant deadline) {
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(anchor.executionId())
                .setTaskId(CompactionWorkerTaskAuthority.taskId(work.attempt().attemptId()))
                .setPlanEpoch(1).setFencingToken(anchor.fencingToken()).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                        .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken()))
                .setWorkerExecutionIdentity(worker.identity());
        return TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).setAttempt(attempt)
                .setTaskKind(TaskKind.TASK_KIND_COMPACT_STAGE).setSecurity(ACTOR)
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("iceberg-local-qualification")
                        .setCpuSlots(1).setJvmHeapBytes(BUDGET.maxWorkingSetBytesPerGroup()).setSpillBytes(4 * MIB)
                        .setObjectStoreReadBytes(BUDGET.maxInputBytesPerGroup())
                        .setObjectStoreWriteBytes(BUDGET.maxOutputBytesPerGroup()))
                .setDeadlineEpochMs(deadline.toEpochMilli()).setCompactionStage(CompactionStageCodec.encode(work)).build();
    }

    private static CatalogExecutionBinding declareCatalog(DataSource db, Map<String, String> properties)
            throws Exception {
        // Real fixture tenant and durable deployment; not production Worker inventory.
        try (var conn = db.getConnection(); var sql = conn.createStatement()) {
            sql.executeUpdate("INSERT INTO tenants(tenant_id,name,status,created_at,updated_at)"
                    + " VALUES('tenant','tenant','ACTIVE',now(),now())");
            sql.executeUpdate("INSERT INTO tenant_user_memberships(user_principal,tenant_id) VALUES('alice','tenant')");
        }
        var descriptor = new CatalogDescriptor("iceberg_local", CatalogType.CONNECTOR, "iceberg",
                CatalogState.ACTIVE, properties, "", Set.of("tenant"));
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(descriptor);
        var declaration = new SourceCatalogDeclaration(
                new SourceCatalogDeployment("iceberg_local", descriptor.incarnationId(), 1),
                "iceberg", properties, Set.of("tenant"));
        return CatalogExecutionBinding.newBuilder().setCatalogName("iceberg_local").setConnectorProvider("iceberg")
                .setCatalogIncarnationId(descriptor.incarnationId()).setCatalogRevision(1)
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)).build();
    }

    private static Map<String, String> storageProperties(DataSource db, String endpoint, String scheme, String region)
            throws Exception {
        String prefix = "native.storage." + scheme + ".";
        var properties = new java.util.HashMap<>(Map.ofEntries(
                Map.entry("type", "jdbc"), Map.entry("warehouse", scheme + "://fixture-bucket/warehouse"),
                Map.entry(prefix + "endpoint", endpoint),
                Map.entry(prefix + "region", region),
                Map.entry(prefix + "path-style-access", "true"),
                Map.entry(prefix + "tls-enabled", "true"),
                Map.entry(prefix + "access-key", "fixture"),
                Map.entry(prefix + "secret-key", "fixture")));
        try (var connection = db.getConnection()) {
            properties.put("uri", connection.getMetaData().getURL().split("\\?", 2)[0]);
            properties.put("jdbc.user", connection.getMetaData().getUserName());
            properties.put("jdbc.schema-version", "V1");
            properties.put("jdbc.currentSchema", connection.getSchema());
            if (db instanceof PGSimpleDataSource pg && pg.getPassword() != null) {
                properties.put("jdbc.password", pg.getPassword());
            }
        }
        return Map.copyOf(properties);
    }

    private static void register(DataSource db, IcebergIndependentCompactionWorker.Endpoint endpoint) throws Exception {
        try (var conn = db.getConnection(); var insert = conn.prepareStatement("""
                INSERT INTO worker_registry(worker_id,host,http_port,transport_port,last_heartbeat_ms,registered_at_ms,
                    admission_domain_id,incarnation_id,capability_inventory_proto) VALUES (?,?,?,8082,?,?,?,?,?)
                """)) {
            insert.setString(1, IcebergIndependentCompactionWorker.WORKER);
            insert.setString(2, "127.0.0.1");
            insert.setInt(3, endpoint.port());
            insert.setLong(4, System.currentTimeMillis());
            insert.setLong(5, System.currentTimeMillis());
            insert.setString(6, endpoint.identity().getAdmissionDomainId());
            insert.setString(7, endpoint.identity().getIncarnationId());
            // Issuance-only fixture records the actual process identity, not Native inventory.
            insert.setString(8, "fixture-unqualified-no-native-inventory");
            assertThat(insert.executeUpdate()).isOne();
        }
    }

    private static CompactionMaintenance maintenance(Catalog sdk, ConnectorMaintenanceRun run) {
        return IcebergIndependentCompactionWorker.maintenance(sdk, ID.namespace().toString(), ID.name(), run);
    }

    /** A real externally produced empty Parquet footer with SDK-derived original metadata, not an empty descriptor. */
    private static void writeEmptyFile(Table table) throws IOException {
        var row = GenericRecord.create(SCHEMA);
        row.setField("name", "empty");
        var partition = new PartitionKey(table.spec(), SCHEMA);
        partition.partition(row);
        String path = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
        try (var writer = new ParquetFileWriter(new Configuration(), ParquetSchemaUtil.convert(SCHEMA, "empty"),
                new org.apache.hadoop.fs.Path(path), ParquetFileWriter.Mode.CREATE)) {
            writer.start();
            writer.end(Map.of());
        }
        var input = table.io().newInputFile(path);
        var file = DataFiles.builder(table.spec()).withInputFile(input)
                .withMetrics(ParquetUtil.fileMetrics(input, MetricsConfig.forTable(table)))
                .withPartition(partition).build();
        assertThat(file.recordCount()).isZero();
        assertThat(file.fileSizeInBytes()).isPositive().isEqualTo(input.getLength());
        table.newAppend().appendFile(file).commit();
    }

    private static void writeFile(Table table, String name, long id, FileFormat format) throws IOException {
        var row = GenericRecord.create(SCHEMA);
        row.setField("id", id);
        row.setField("name", name);
        var partition = new PartitionKey(table.spec(), SCHEMA);
        partition.partition(row);
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID()
                + "." + format.name().toLowerCase(Locale.ROOT));
        DataWriter<Record> writer = switch (format) {
            case PARQUET -> Parquet.writeData(output).schema(SCHEMA).createWriterFunc(GenericParquetWriter::create)
                    .withSpec(table.spec()).withPartition(partition).build();
            case ORC -> ORC.writeData(output).schema(SCHEMA).createWriterFunc(GenericOrcWriter::buildWriter)
                    .withSpec(table.spec()).withPartition(partition).build();
            default -> throw new IllegalArgumentException("Unsupported fixture input " + format);
        };
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }
}
