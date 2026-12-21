package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.expressions.Expressions;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.types.DataTypes;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.indexing.storage.NativeIndexArtifactLayout;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DurableIndexBuildService;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.NativeIndexOutputFixture;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.evolution.IndexSchemaRebuildPolicy;
import org.pangrova.indexing.config.ConsistencyConfig;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.config.LifecycleConfig;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;
import org.pangrova.persistence.generation.postgresql.job.PostgresGenerationJobStore;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.postgresql.ds.PGSimpleDataSource;

import java.util.concurrent.atomic.AtomicReference;
import java.nio.file.Path;
import java.time.Instant;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexMaintenanceTestFixture.INDEX;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexMaintenanceTestFixture.TENANT;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexMaintenanceTestFixture.actor;

/** Actual SDK selected sources and durable PG publication maintenance, not Worker execution or physical artifact proof. */
class NativeIndexMaintenanceSourceIntegrationTest extends ContainerTestBase {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "items");

    @TempDir
    Path directory;

    @Test
    void actualHistoricalPinSurvivesSameSnapshotCatalogIncarnationChange() throws Exception {
        verifyIncarnation(false);
    }

    @Test
    void actualEmptyPublicationDoesNotRebindToAnotherEmptyIncarnation() throws Exception {
        verifyIncarnation(true);
    }

    @Test
    void actualRetiredNativeOwnerCanResumeAutomaticMaintenanceWithoutResurrectingPublication() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_retired_resume");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            append(table);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(
                    db, connector, directory.resolve("indexes"), "iceberg", false)) {
                var original = fixture.publishCurrent();
                append(table);
                String target = fixture.actualSnapshotFiles().snapshotId();
                fixture.checker.checkAll();
                fixture.assertRetired(original, "native_source_snapshot_changed");
                try (var enabled = fixture.checker(true, "retired-enabled")) {
                    enabled.checkAll();
                    fixture.assertRetiredReplacement(original, target, 2);
                }
            }
        }
    }

    @Test
    void actualRetiredNativeExpiredSnapshotWithOriginalOwnerCanBuildFresh() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_retired_expired");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            append(table);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(
                    db, connector, directory.resolve("indexes"), "iceberg", false)) {
                var original = fixture.publishCurrent();
                append(table);
                String target = fixture.actualSnapshotFiles().snapshotId();
                fixture.checker.checkAll();
                fixture.assertRetired(original, "native_source_snapshot_changed");
                var provider = fixture.accessors.forSession(SessionContextConverter.toConnectorSession(
                        actor(), "cat", "db")).resolveSnapshotPinProvider();
                var owner = new SnapshotPinOwner(INDEX, original.pin().generation(), original.pin().attemptId());
                Instant cutoff = Instant.now().plusSeconds(1);
                fixture.reclaimRetiredOutputs(original, cutoff);
                assertThat(fixture.jobs.claimSnapshotPinCleanup(TENANT, original.pin().pinOwner(),
                        cutoff, cutoff, cutoff.plus(Duration.ofHours(2)))).hasValueSatisfying(pin ->
                                assertThat(pin.state()).isEqualTo(SnapshotPinState.RELEASING));
                provider.unpinSnapshot("cat", "db", "items", original.active().sourceSnapshot(), owner);
                assertThat(fixture.jobs.markSnapshotPinReleased(TENANT, original.pin().pinOwner(),
                        cutoff.plus(Duration.ofHours(2)))).isTrue();
                var released = fixture.jobs.findSnapshotPinForJob(TENANT, original.jobId()).orElseThrow();
                assertThat(released.state()).isEqualTo(SnapshotPinState.RELEASED);
                table.refresh();
                table.expireSnapshots().expireSnapshotId(Long.parseLong(original.active().sourceSnapshot()))
                        .cleanExpiredFiles(false).commit();
                try (var enabled = fixture.checker(true, "retired-expired-enabled")) {
                    enabled.checkAll();
                    enabled.checkAll();
                    fixture.assertRetiredReplacementWithOriginalPinState(original, target, 2, released);
                    assertThat(table.snapshot(Long.parseLong(original.active().sourceSnapshot()))).isNull();
                    assertThat(provider.getSnapshotPinsForIndex("cat", "db", "items", INDEX))
                            .noneMatch(pin -> pin.snapshotToken().equals(original.active().sourceSnapshot()));
                }
            }
        }
    }

    @Test
    void actualRetiredOriginalPinCleanupDoesNotAuthorizeReuseOrBlockFreshBuild() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_retired_cleanup_race");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            append(table);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(
                    db, connector, directory.resolve("indexes"), "iceberg", false)) {
                var original = fixture.publishCurrent();
                append(table);
                String target = fixture.actualSnapshotFiles().snapshotId();
                fixture.checker.checkAll();
                fixture.assertRetired(original, "native_source_snapshot_changed");
                Instant cutoff = Instant.now().plusSeconds(1);
                fixture.reclaimRetiredOutputs(original, cutoff);
                var claimed = fixture.jobs.claimSnapshotPinCleanup(TENANT, original.pin().pinOwner(),
                        cutoff, cutoff, cutoff.plus(Duration.ofHours(2))).orElseThrow();
                assertThat(claimed.state()).isEqualTo(SnapshotPinState.RELEASING);
                try (var enabled = fixture.checker(true, "retired-cleanup-enabled")) {
                    enabled.checkAll();
                    fixture.assertRetiredReplacementWithOriginalPinState(original, target, 2, claimed);
                }
            }
        }
    }

    @Test
    void actualRetiredNativeRecreatedOwnerRequiresExplicitRebuild() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_retired_changed");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            append(table);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(
                    db, connector, directory.resolve("indexes"), "iceberg", false)) {
                var original = fixture.publishCurrent();
                append(table);
                String target = fixture.actualSnapshotFiles().snapshotId();
                fixture.checker.checkAll();
                fixture.assertRetired(original, "native_source_snapshot_changed");
                replaceCatalogOwner(catalog, table, false, true);
                try (var enabled = fixture.checker(true, "retired-changed-enabled")) {
                    enabled.checkAll();
                    enabled.checkAll();
                    fixture.assertRetired(original, IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
                    assertThat(fixture.indexes.findIndexGenerationSubmissionAttempt(INDEX, 1, target)).isEmpty();
                }
            }
        }
    }

    @Test
    void actualRetiredNativeOriginalOwnerRecoversInterruptedTargetPin() throws Exception {
        verifyRetiredRecovery(false);
    }

    @Test
    void actualRetiredNativeRecreatedOwnerCannotRecoverInterruptedTargetPin() throws Exception {
        verifyRetiredRecovery(true);
    }

    private void verifyRetiredRecovery(boolean recreate) throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource(
                recreate ? "native_retired_recover_changed" : "native_retired_recover");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            append(table);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(
                    db, connector, directory.resolve("indexes"), "iceberg", false)) {
                var original = fixture.publishCurrent();
                append(table);
                String target = fixture.actualSnapshotFiles().snapshotId();
                fixture.checker.checkAll();
                fixture.assertRetired(original, "native_source_snapshot_changed");
                var previous = fixture.indexes.findIndex(INDEX).orElseThrow();
                Instant reserved = Instant.now().truncatedTo(ChronoUnit.MICROS);
                String attempt = java.util.UUID.randomUUID().toString();
                assertThat(fixture.indexes.beginNativeIndexGeneration(INDEX, 1, target, reserved,
                        previous.updatedAt(), previous.state(), previous.generation(), null, attempt)).isTrue();
                var requested = previous.withGeneration(1, reserved).withBuildSnapshotId(target, reserved);
                fixture.interruptAfterPin.set(true);
                assertThatThrownBy(() -> fixture.service.submitReplacement(previous, requested, attempt))
                        .hasMessageContaining("fixture interrupted after actual physical pin");
                String owner = new SnapshotPinOwner(INDEX, 1, attempt).id();
                fixture.ageUnboundIntent(owner);
                if (recreate) {
                    replaceCatalogOwner(catalog, table, false, true);
                    assertThat(fixture.service.recoverUnboundSnapshotPins(() -> true)).isZero();
                    fixture.assertRetired(original, IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
                    assertThat(fixture.jobs.findSnapshotPin(TENANT, owner).orElseThrow().state())
                            .isEqualTo(SnapshotPinState.INTENDED);
                    assertThat(fixture.jobs.findJob(TENANT,
                            NativeIndexArtifactLayout.attempt(TENANT, requested, attempt).jobId())).isEmpty();
                } else {
                    assertThat(fixture.service.recoverUnboundSnapshotPins(() -> true)).isOne();
                    fixture.assertRetiredReplacement(original, target, 2);
                }
            }
        }
    }

    @Test
    void actualIcebergNonemptyAppendRebuildsCompleteSelectedInventory() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_nonempty_append");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            append(table);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(db, connector, directory.resolve("indexes"))) {
                var original = fixture.publishCurrent();
                append(table);
                var current = fixture.actualSnapshotFiles();
                assertThat(current.files()).hasSize(2);
                fixture.checker.checkAll();
                fixture.assertFreshReplacement(original, current.snapshotId(), 2);
            }
        }
    }

    @Test
    void actualExpiredOriginalSnapshotAllowsSameOwnerFreshBuildWithoutRebinding() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_nonempty_expired");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            append(table);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(db, connector, directory.resolve("indexes"))) {
                var original = fixture.publishCurrent();
                append(table);
                var provider = fixture.accessors.forSession(SessionContextConverter.toConnectorSession(
                        actor(), "cat", "db")).resolveSnapshotPinProvider();
                var oldOwner = new SnapshotPinOwner(INDEX, original.pin().generation(), original.pin().attemptId());
                provider.unpinSnapshot("cat", "db", "items", original.active().sourceSnapshot(), oldOwner);
                table.refresh();
                table.expireSnapshots().expireSnapshotId(Long.parseLong(original.active().sourceSnapshot()))
                        .cleanExpiredFiles(false).commit();
                assertThat(table.snapshot(Long.parseLong(original.active().sourceSnapshot()))).isNull();
                var current = fixture.actualSnapshotFiles();
                fixture.checker.checkAll();
                fixture.checker.checkAll();
                fixture.assertFreshReplacement(original, current.snapshotId(), 2);
                var attempt = fixture.indexes.findIndexGenerationSubmissionAttempt(INDEX, 1, current.snapshotId());
                fixture.commitEvent(current.snapshotId(), CommitEventType.APPEND,
                        current.files().stream().map(file -> file.path()).toList(), List.of(), false);
                fixture.assertFreshReplacement(original, current.snapshotId(), 2);
                assertThat(fixture.indexes.findIndexGenerationSubmissionAttempt(INDEX, 1, current.snapshotId()))
                        .isEqualTo(attempt);
            }
        }
    }

    @Test
    void actualRecreatedNonemptyOwnerWithRetainedHistoryIsExplicitlyUnqualified() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_nonempty_wrong_owner");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            append(table);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(db, connector, directory.resolve("indexes"))) {
                var original = fixture.publishCurrent();
                var replaced = replaceCatalogOwner(catalog, table, false, true);
                append(replaced);
                var provider = fixture.accessors.forSession(SessionContextConverter.toConnectorSession(
                        actor(), "cat", "db")).resolveSnapshotPinProvider();
                var oldOwner = new SnapshotPinOwner(INDEX, original.pin().generation(), original.pin().attemptId());
                provider.validateSnapshotPin("cat", "db", "items", original.active().sourceSnapshot(), oldOwner);
                var oldJob = fixture.jobs.findJob(TENANT, original.jobId()).orElseThrow();
                assertThatThrownBy(() -> fixture.service.validateSnapshotPin(oldJob))
                        .isInstanceOf(GenerationSourceUnqualifiedException.class)
                        .hasMessageContaining("differs from its original incarnation");
                var current = fixture.actualSnapshotFiles();
                fixture.commitEvent(current.snapshotId(), CommitEventType.APPEND,
                        current.files().stream().map(file -> file.path()).toList(), List.of());
                fixture.checker.checkAll();
                fixture.assertNoReplacement(original, current.snapshotId(), IndexState.STALE);
                assertThat(fixture.indexes.findIndex(INDEX).orElseThrow().staleReason())
                        .isEqualTo(IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
            }
        }
    }

    @Test
    void actualNonemptyDestructiveCommitRebuildsOnlyTheSelectedRemainingFiles() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_nonempty_delete");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            append(table);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(db, connector, directory.resolve("indexes"))) {
                var original = fixture.publishCurrent();
                var removed = fixture.actualSnapshotFiles().files().stream().map(file -> file.path()).toList();
                table.newDelete().deleteFromRowFilter(Expressions.alwaysTrue()).commit();
                var current = fixture.actualSnapshotFiles();
                assertThat(current.files()).isEmpty();
                fixture.commitEvent(current.snapshotId(), CommitEventType.DELETE, List.of(), removed);
                assertThat(fixture.indexes.findIndex(INDEX).orElseThrow().staleReason())
                        .isEqualTo("source_delete_commit");
                fixture.assertNoReplacement(original, current.snapshotId(), IndexState.STALE);
                fixture.checker.checkAll();
                fixture.assertFreshReplacement(original, current.snapshotId(), 0);
            }
        }
    }

    @Test
    void actualNonemptyOwnerRecoversInterruptedTargetPinWithoutReleasingOriginal() throws Exception {
        verifyNonemptyRecovery(false);
    }

    @Test
    void actualRecreatedNonemptyOwnerCannotRecoverInterruptedTargetPin() throws Exception {
        verifyNonemptyRecovery(true);
    }

    private void verifyNonemptyRecovery(boolean recreate) throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource(
                recreate ? "native_nonempty_recover_recreated" : "native_nonempty_recover");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            append(table);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(db, connector, directory.resolve("indexes"))) {
                var original = fixture.publishCurrent();
                append(table);
                String snapshot = fixture.actualSnapshotFiles().snapshotId();
                var previous = fixture.indexes.findIndex(INDEX).orElseThrow();
                Instant reserved = Instant.now().truncatedTo(ChronoUnit.MICROS);
                String attempt = java.util.UUID.randomUUID().toString();
                assertThat(fixture.indexes.beginNativeIndexGeneration(INDEX, 1, snapshot, reserved,
                        previous.updatedAt(), previous.state(), previous.generation(), null, attempt)).isTrue();
                var requested = previous.withGeneration(1, reserved).withBuildSnapshotId(snapshot, reserved);
                fixture.interruptAfterPin.set(true);
                assertThatThrownBy(() -> fixture.service.submitReplacement(previous, requested, attempt))
                        .hasMessageContaining("fixture interrupted after actual physical pin");
                String owner = new SnapshotPinOwner(INDEX, 1, attempt).id();
                assertThat(fixture.jobs.findSnapshotPin(TENANT, owner).orElseThrow().state())
                        .isEqualTo(SnapshotPinState.INTENDED);
                fixture.ageUnboundIntent(owner);
                if (recreate) {
                    replaceCatalogOwner(catalog, table, false, true);
                    assertThat(fixture.service.recoverUnboundSnapshotPins(() -> true)).isZero();
                    assertThat(fixture.indexes.findIndex(INDEX).orElseThrow()).satisfies(descriptor -> {
                        assertThat(descriptor.state()).isEqualTo(IndexState.STALE);
                        assertThat(descriptor.staleReason())
                                .isEqualTo(IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
                    });
                    assertThat(fixture.jobs.findSnapshotPin(TENANT, owner).orElseThrow().state())
                            .isEqualTo(SnapshotPinState.INTENDED);
                    assertThat(fixture.jobs.findJob(TENANT,
                            NativeIndexArtifactLayout.attempt(TENANT, requested, attempt).jobId())).isEmpty();
                    assertThat(fixture.indexes.findActiveIndexGeneration(INDEX)).contains(original.active());
                    assertThat(fixture.jobs.findSnapshotPinForJob(TENANT, original.jobId())).contains(original.pin());
                } else {
                    assertThat(fixture.service.recoverUnboundSnapshotPins(() -> true)).isOne();
                    fixture.assertFreshReplacement(original, snapshot, 2);
                }
            }
        }
    }

    @Test
    void actualIcebergFirstAppendQueuesCompleteFreshGenerationFromTheOriginalEmptyOwner() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_empty_iceberg_append");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(db, connector, directory.resolve("indexes"))) {
                var empty = fixture.current();
                String oldJob = fixture.publish(SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT, empty);
                var original = fixture.original(oldJob);
                append(table);
                var target = fixture.current();
                String snapshot = Long.toString(target.snapshotId().orElseThrow());
                fixture.checker.checkAll();
                fixture.assertFreshReplacement(original, snapshot, 1);
            }
        }
    }

    @Test
    void actualPaimonFirstAppendThroughDurableCommitLogQueuesCompleteFreshGeneration() throws Exception {
        verifyPaimonAppend(false);
    }

    @Test
    void actualPaimonNonemptyAppendThroughDurableCommitLogQueuesCompleteFreshGeneration() throws Exception {
        verifyPaimonAppend(true);
    }

    private void verifyPaimonAppend(boolean nonempty) throws Exception {
        var db = SharedPostgresContainer.migratedDataSource(
                nonempty ? "native_nonempty_paimon_append" : "native_empty_paimon_append");
        String warehouse = directory.resolve("paimon").toUri().toString();
        var options = new Options();
        options.setString("warehouse", warehouse);
        var name = Identifier.create("db", "items");
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(name, org.apache.paimon.schema.Schema.newBuilder()
                    .column("embedding", DataTypes.ARRAY(DataTypes.FLOAT()))
                    .option("pangrova.vector.dimension.embedding", "3")
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("compaction.min.file-num", "50").build(), false);
            var connector = new PaimonConnectorFactory().create("cat", Map.of("warehouse", warehouse,
                    "temp-dir", directory.resolve("spill").toString()), Optional::empty);
            try (var fixture = new NativeIndexMaintenanceTestFixture(db, connector, directory.resolve("indexes"), "paimon")) {
                if (nonempty) appendPaimon(catalog.getTable(name));
                var original = fixture.publishCurrent();
                appendPaimon(catalog.getTable(name));
                var current = fixture.actualSnapshotFiles();
                fixture.commitEvent(current.snapshotId(), CommitEventType.APPEND,
                        current.files().stream().map(file -> file.path()).toList(), List.of());
                fixture.assertFreshReplacement(original, current.snapshotId(), nonempty ? 2 : 1);
            }
        }
    }

    @Test
    void actualDestructiveCommitAfterFirstWriteRetainsEmptyPublicationUntilFullReplacement() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_empty_destructive");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(db, connector, directory.resolve("indexes"))) {
                String oldJob = fixture.publish(SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT, fixture.current());
                var original = fixture.original(oldJob);
                append(table);
                var removed = fixture.actualSnapshotFiles().files().stream().map(file -> file.path()).toList();
                table.newDelete().deleteFromRowFilter(Expressions.alwaysTrue()).commit();
                var current = fixture.actualSnapshotFiles();
                assertThat(current.files()).isEmpty();
                fixture.commitEvent(current.snapshotId(), CommitEventType.DELETE, List.of(), removed);
                assertThat(fixture.indexes.findIndex(INDEX).orElseThrow()).satisfies(descriptor -> {
                    assertThat(descriptor.state()).isEqualTo(IndexState.STALE);
                    assertThat(descriptor.staleReason()).isEqualTo("source_delete_commit");
                });
                assertThat(fixture.indexes.findActiveIndexGeneration(INDEX)).contains(original.active());
                assertThat(fixture.jobs.findSnapshotPinForJob(TENANT, oldJob)).contains(original.pin());
                fixture.checker.checkAll();
                fixture.assertFreshReplacement(original, current.snapshotId(), 0);
            }
        }
    }

    @Test
    void actualRecreatedOwnerCannotAdoptEmptyPublicationOrRecoverUnboundSubmission() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_empty_recovery");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(db, connector, directory.resolve("indexes"))) {
                String oldJob = fixture.publish(SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT, fixture.current());
                var active = fixture.indexes.findActiveIndexGeneration(INDEX).orElseThrow();
                var pin = fixture.jobs.findSnapshotPinForJob(TENANT, oldJob).orElseThrow();
                append(table);
                String snapshot = fixture.actualSnapshotFiles().snapshotId();
                var previous = fixture.indexes.findIndex(INDEX).orElseThrow();
                Instant reserved = Instant.now().truncatedTo(ChronoUnit.MICROS);
                String attempt = java.util.UUID.randomUUID().toString();
                assertThat(fixture.indexes.beginNativeIndexGeneration(INDEX, 1, snapshot, reserved,
                        previous.updatedAt(), previous.state(), previous.generation(), null, attempt)).isTrue();
                var requested = previous.withGeneration(1, reserved).withBuildSnapshotId(snapshot, reserved);

                replaceCatalogOwner(catalog, table, false);
                assertThat(fixture.current().snapshotId()).hasValue(Long.parseLong(snapshot));
                assertThatThrownBy(() -> fixture.service.submitReplacement(previous, requested, attempt))
                        .isInstanceOf(GenerationSourceUnqualifiedException.class);
                String owner = new SnapshotPinOwner(INDEX, 1, attempt).id();
                assertThat(fixture.jobs.findSnapshotPin(TENANT, owner).orElseThrow().state())
                        .isEqualTo(SnapshotPinState.INTENDED);
                var provider = fixture.accessors.forSession(SessionContextConverter.toConnectorSession(
                        actor(), "cat", "db")).resolveSnapshotPinProvider();
                assertThat(provider.getSnapshotPinsForIndex("cat", "db", "items", INDEX)).isEmpty();
                String jobId = NativeIndexArtifactLayout.attempt(TENANT, requested, attempt).jobId();
                assertThat(fixture.jobs.findJob(TENANT, jobId)).isEmpty();
                fixture.ageUnboundIntent(owner);
                assertThat(fixture.service.recoverUnboundSnapshotPins(() -> true)).isZero();
                assertThat(fixture.indexes.findIndex(INDEX).orElseThrow()).satisfies(descriptor -> {
                    assertThat(descriptor.state()).isEqualTo(IndexState.STALE);
                    assertThat(descriptor.staleReason()).isEqualTo(IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
                });
                assertThat(fixture.jobs.findJob(TENANT, jobId)).isEmpty();
                assertThat(fixture.jobs.findSnapshotPin(TENANT, owner).orElseThrow().state())
                        .isEqualTo(SnapshotPinState.INTENDED);
                assertThat(fixture.indexes.findActiveIndexGeneration(INDEX)).contains(active);
                assertThat(fixture.jobs.findSnapshotPinForJob(TENANT, oldJob)).contains(pin);
            }
        }
    }

    @Test
    void actualEmptyOwnerFirstSnapshotRecoveryReplaysItsOriginalPhysicalPin() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_empty_same_owner_recovery");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(db, connector, directory.resolve("indexes"))) {
                var original = fixture.original(fixture.publish(
                        SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT, fixture.current()));
                append(table);
                String snapshot = fixture.actualSnapshotFiles().snapshotId();
                var previous = fixture.indexes.findIndex(INDEX).orElseThrow();
                Instant reserved = Instant.now().truncatedTo(ChronoUnit.MICROS);
                String attempt = java.util.UUID.randomUUID().toString();
                assertThat(fixture.indexes.beginNativeIndexGeneration(INDEX, 1, snapshot, reserved,
                        previous.updatedAt(), previous.state(), previous.generation(), null, attempt)).isTrue();
                var requested = previous.withGeneration(1, reserved).withBuildSnapshotId(snapshot, reserved);
                fixture.interruptAfterPin.set(true);
                assertThatThrownBy(() -> fixture.service.submitReplacement(previous, requested, attempt))
                        .hasMessageContaining("fixture interrupted after actual physical pin");
                String owner = new SnapshotPinOwner(INDEX, 1, attempt).id();
                assertThat(fixture.jobs.findSnapshotPin(TENANT, owner).orElseThrow().state())
                        .isEqualTo(SnapshotPinState.INTENDED);
                var provider = fixture.accessors.forSession(SessionContextConverter.toConnectorSession(
                        actor(), "cat", "db")).resolveSnapshotPinProvider();
                assertThat(provider.getSnapshotPinsForIndex("cat", "db", "items", INDEX))
                        .singleElement().satisfies(reference -> assertThat(reference.owner().id()).isEqualTo(owner));
                fixture.ageUnboundIntent(owner);
                assertThat(fixture.service.recoverUnboundSnapshotPins(() -> true)).isOne();
                assertThat(fixture.service.recoverUnboundSnapshotPins(() -> true)).isZero();
                fixture.assertFreshReplacement(original, snapshot, 1);
            }
        }
    }

    @Test
    void actualRecreatedEmptyOwnerWithFirstWriteRequiresExplicitRebuildBeforeReservation() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_empty_wrong_owner");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(db, connector, directory.resolve("indexes"))) {
                var original = fixture.original(fixture.publish(
                        SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT, fixture.current()));
                var replacement = replaceCatalogOwner(catalog, table, true);
                append(replacement);
                String snapshot = fixture.actualSnapshotFiles().snapshotId();
                fixture.checker.checkAll();
                fixture.checker.checkAll();
                assertThat(fixture.indexes.findIndex(INDEX).orElseThrow()).satisfies(descriptor -> {
                    assertThat(descriptor.state()).isEqualTo(IndexState.STALE);
                    assertThat(descriptor.staleReason()).isEqualTo(IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
                });
                assertThat(fixture.indexes.findIndexGenerationSubmissionAttempt(INDEX, 1, snapshot)).isEmpty();
                assertThat(fixture.indexes.findActiveIndexGeneration(INDEX)).contains(original.active());
                assertThat(fixture.jobs.findSnapshotPinForJob(TENANT, original.jobId())).contains(original.pin());
            }
        }
    }

    @Test
    void disabledMaintenanceRetainsOriginalEmptyGenerationUntilAuthorizedRefreshIsEnabled() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("native_empty_disabled");
        try (var catalog = icebergCatalog(db)) {
            var table = createVectorTable(catalog);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(db, connector, directory.resolve("indexes"), "iceberg", false)) {
                var original = fixture.original(fixture.publish(
                        SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT, fixture.current()));
                append(table);
                String snapshot = fixture.actualSnapshotFiles().snapshotId();
                fixture.checker.checkAll();
                assertThat(fixture.indexes.findIndex(INDEX).orElseThrow()).satisfies(descriptor -> {
                    assertThat(descriptor.state()).isEqualTo(IndexState.STALE);
                    assertThat(descriptor.staleReason()).isEqualTo("source_empty_to_snapshot");
                });
                assertThat(fixture.indexes.findActiveIndexGeneration(INDEX)).contains(original.active());
                assertThat(fixture.jobs.findSnapshotPinForJob(TENANT, original.jobId())).contains(original.pin());
                assertThat(fixture.indexes.findIndexGenerationSubmissionAttempt(INDEX, 1, snapshot)).isEmpty();
                try (var enabled = fixture.checker(true, "enabled-empty-maintenance")) {
                    enabled.checkAll();
                }
                fixture.assertFreshReplacement(original, snapshot, 1);
            }
        }
    }

    private JdbcCatalog icebergCatalog(PGSimpleDataSource db) {
        var configuration = new Configuration();
        var catalog = new JdbcCatalog(ignored -> new HadoopFileIO(configuration), null, true);
        catalog.initialize("cat", Map.of("uri", db.getURL(), "jdbc.user", db.getUser(),
                "jdbc.password", Objects.toString(db.getPassword(), ""),
                "warehouse", directory.resolve("warehouse").toUri().toString()));
        catalog.createNamespace(Namespace.of("db"));
        return catalog;
    }

    private static Table createVectorTable(JdbcCatalog catalog) {
        var table = catalog.createTable(TABLE,
                new Schema(Types.NestedField.optional(1, "embedding",
                        Types.ListType.ofOptional(2, Types.FloatType.get()))));
        table.updateProperties().set("pangrova.vector.dimension.embedding", "3").commit();
        return table;
    }

    static void assertUnqualifiedHistoricalPublication(JdbcIndexMetadataStore indexes,
            PostgresGenerationJobStore builds, Path directory) {
        String indexId = NativeIndexCoverageLifecycleIntegrationTest.INDEX;
        var active = indexes.findActiveIndexGeneration(indexId).orElseThrow();
        var registry = NativeIndexCoverageLifecycleIntegrationTest.registry(
                NativeIndexCoverageLifecycleIntegrationTest.snapshotMetadata());
        var coordinator = NativeIndexCoverageLifecycleIntegrationTest.buildCoordinator();
        try (var nativeBuilds = new DurableIndexBuildService(
                builds, indexes, registry, NativeIndexOutputFixture.ROOT, session -> null, NativeIndexOutputFixture::admit);
             var checker = new IndexConsistencyChecker(new IndexConsistencyContext(
                     indexes, new IndexBuildServices(coordinator, nativeBuilds), new ConnectorAccessorResolver(registry),
                     new IndexingConfig(directory.toString(), false, null,
                             new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, true, 2), null)),
                     new MaintenanceLeaderElection(new InMemoryDistributedLease(), "legacy-source-maintenance")), null)) {
            checker.checkAll();
            checker.checkAll();
            assertThat(indexes.findIndex(indexId).orElseThrow()).satisfies(current -> {
                assertThat(current.state()).isEqualTo(IndexState.STALE);
                assertThat(current.staleReason()).isEqualTo(IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
                assertThat(current.generation()).isZero();
            });
            assertThat(indexes.findActiveIndexGeneration(indexId)).contains(active);
        } finally {
            coordinator.close();
            registry.shutdown();
        }
    }

    private void verifyIncarnation(boolean empty) throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource(
                empty ? "native_maintenance_empty" : "native_maintenance_incarnation");
        var configuration = new Configuration();
        try (var catalog = new JdbcCatalog(ignored -> new HadoopFileIO(configuration), null, true)) {
            catalog.initialize("cat", Map.of("uri", db.getURL(), "jdbc.user", db.getUser(),
                    "jdbc.password", Objects.toString(db.getPassword(), ""),
                    "warehouse", directory.resolve("warehouse").toUri().toString()));
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TABLE,
                    new Schema(Types.NestedField.optional(1, "embedding",
                            Types.ListType.ofOptional(2, Types.FloatType.get()))));
            table.updateProperties().set("pangrova.vector.dimension.embedding", "3").commit();
            if (!empty) append(table);
            String snapshot = empty ? SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT
                    : Long.toString(table.currentSnapshot().snapshotId());
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(configuration), Set.of());
            try (var fixture = new NativeIndexMaintenanceTestFixture(db, connector, directory.resolve("indexes"))) {
                var selected = fixture.current();
                var jobId = fixture.publish(snapshot, selected);
                var active = fixture.indexes.findActiveIndexGeneration(INDEX).orElseThrow();
                var pin = fixture.jobs.findSnapshotPinForJob(TENANT, jobId).orElseThrow();
                assertThat(pin.state()).isEqualTo(SnapshotPinState.PINNED);
                assertThat(fixture.service.publishedSourceProof(
                        fixture.indexes.findIndex(INDEX).orElseThrow(), active)).contains(new NativeSourceIdentity(selected.sourceIdentity(), selected.physicalOwner().orElseThrow().identity()));

                fixture.checker.checkAll();
                assertThat(fixture.indexes.findIndex(INDEX).orElseThrow().state()).isEqualTo(IndexState.READY);
                assertThat(fixture.indexes.findActiveIndexGeneration(INDEX)).contains(active);

                // Real catalog replacement preserves original objects and metadata;
                // the old exact pin ledger is not rewritten to the new table owner.
                var replacementRef = new AtomicReference<Table>();
                fixture.checkDuringCoverage(() -> replacementRef.set(replaceCatalogOwner(catalog, table, empty)));
                var replacement = replacementRef.get();
                assertThat(fixture.indexes.findIndex(INDEX).orElseThrow().state()).isEqualTo(IndexState.READY);
                assertThat(fixture.indexes.findActiveIndexGeneration(INDEX)).contains(active);
                assertThat(fixture.jobs.findSnapshotPinForJob(TENANT, jobId)).contains(pin);
                if (empty) {
                    assertThat(replacement.currentSnapshot()).isNull();
                } else {
                    assertThat(Long.toString(replacement.currentSnapshot().snapshotId())).isEqualTo(snapshot);
                }
                var current = fixture.current();
                assertThat(current.snapshotId()).isEqualTo(selected.snapshotId());
                assertThat(current.sourceIdentity()).isNotEqualTo(selected.sourceIdentity());

                fixture.checker.checkAll();
                fixture.checker.checkAll();
                assertThat(fixture.indexes.findIndex(INDEX).orElseThrow()).satisfies(descriptor -> {
                    assertThat(descriptor.state()).isEqualTo(IndexState.STALE);
                    assertThat(descriptor.staleReason()).isEqualTo(IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
                    assertThat(descriptor.generation()).isZero();
                });
                assertThat(fixture.indexes.findActiveIndexGeneration(INDEX)).contains(active);
                assertThat(fixture.jobs.findSnapshotPinForJob(TENANT, jobId)).contains(pin);
            }
        }
    }

    private static Table replaceCatalogOwner(JdbcCatalog catalog, Table original, boolean empty) {
        return replaceCatalogOwner(catalog, original, empty, false);
    }

    private static Table replaceCatalogOwner(JdbcCatalog catalog, Table original, boolean empty, boolean retainHistory) {
        original.refresh();
        var fresh = TableMetadata.newTableMetadata(
                original.schema(), original.spec(), original.location(), original.properties());
        if (retainHistory) {
            // Establish a real adjacent declaration commit under the new owner,
            // rather than presenting copied snapshots as proven original history.
            String createdPath = original.location() + "/metadata/00000-new-owner-"
                    + java.util.UUID.randomUUID() + ".metadata.json";
            TableMetadataParser.write(fresh, original.io().newOutputFile(createdPath));
            assertThat(catalog.dropTable(TABLE, false)).isTrue();
            var replacement = catalog.registerTable(TABLE, createdPath);
            var operations = ((org.apache.iceberg.HasTableOperations) replacement).operations();
            var base = operations.current();
            var imported = TableMetadata.buildFrom(base);
            original.snapshots().forEach(imported::addSnapshot);
            original.refs().forEach(imported::setRef);
            operations.commit(base, imported.build());
            replacement.refresh();
            return replacement;
        }
        var replacementMetadata = empty ? fresh : TableMetadata.buildFrom(fresh)
                .setBranchSnapshot(original.currentSnapshot(), "main").build();
        String path = original.location() + "/metadata/another-owner.metadata.json";
        TableMetadataParser.write(replacementMetadata, original.io().newOutputFile(path));
        assertThat(catalog.dropTable(TABLE, false)).isTrue();
        return catalog.registerTable(TABLE, path);
    }

    static void appendPaimon(org.apache.paimon.table.Table table) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(GenericRow.of(new GenericArray(new float[]{1, 2, 3})));
            commit.commit(writer.prepareCommit());
        }
    }

    private static void append(Table table) throws Exception {
        String path = table.location() + "/data/actual-row-" + java.util.UUID.randomUUID() + ".parquet";
        try (var out = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).build()) {
            var row = GenericRecord.create(table.schema());
            row.setField("embedding", List.of(1.0f, 2.0f, 3.0f));
            out.add(row);
        }
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                .withRecordCount(1).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build()).commit();
    }

}
