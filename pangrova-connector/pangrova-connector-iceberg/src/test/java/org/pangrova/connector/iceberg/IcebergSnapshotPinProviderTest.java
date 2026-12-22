package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.connector.SnapshotPinTags;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergSnapshotPinProviderTest {
    @TempDir Path warehouse;

    @Test
    void ordinaryRefChangesCannotImpersonateOrRemoveRetentionOwners() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"), new Schema(
                    Types.NestedField.required(1, "id", Types.LongType.get())));
            table.newFastAppend().appendFile(DataFiles.builder(table.spec())
                    .withPath(table.location() + "/data/items.parquet").withFormat(FileFormat.PARQUET)
                    .withRecordCount(1).withFileSizeInBytes(32).build()).commit();
            long snapshot = table.currentSnapshot().snapshotId();
            var handle = org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory.fromTable(
                    "db", "items", table);
            var options = org.pangrova.connector.api.metadata.BranchCreationOptions.current();
            for (String tag : Set.of(SnapshotPinTags.forSnapshot("index", 1, "build", Long.toString(snapshot)),
                    IcebergMaterializationPins.tagName("refresh", snapshot), "pangrova_index_unknown")) {
                assertThatThrownBy(() -> IcebergRefOperations.createTag(table, handle, tag))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("reserved");
                assertThatThrownBy(() -> IcebergRefOperations.createBranch(table, handle, tag, options))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("reserved");
                table.manageSnapshots().createTag(tag, snapshot).setMaxRefAgeMs(tag, Long.MAX_VALUE).commit();
                assertThatThrownBy(() -> IcebergRefOperations.dropTag(table, handle, tag))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("reserved");
                table.refresh();
                assertThat(table.refs().get(tag).snapshotId()).isEqualTo(snapshot);
            }
            String held = IcebergMaterializationPins.tagName("refresh", snapshot);
            long deadline = System.currentTimeMillis() + 1000;
            assertThat(IcebergSnapshotExpiration.preview(table, 1, deadline)).isZero();
            table.manageSnapshots().setMaxRefAgeMs(held, 1L).commit();
            assertThatThrownBy(() -> IcebergSnapshotExpiration.preview(table, 1, deadline))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
            assertThatThrownBy(() -> IcebergSnapshotExpiration.commit(catalog, table, 1, deadline))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
            table.refresh();
            assertThat(table.refs()).containsKey(held);
            IcebergRefOperations.createTag(table, handle, "release");
            IcebergRefOperations.dropTag(table, handle, "release");
            assertThat(table.refs()).doesNotContainKey("release");
        }
    }

    @Test
    void datasetRetentionSurvivesRealExpiryAndRejectsWrongIncarnation() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        var id = TableIdentifier.of("db", "training");
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(id, new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            table.newFastAppend().appendFile(DataFiles.builder(table.spec())
                    .withPath(table.location() + "/data/first.parquet").withFormat(FileFormat.PARQUET)
                    .withRecordCount(1).withFileSizeInBytes(32).build()).commit();
            long old = table.currentSnapshot().snapshotId();
            String token = Long.toString(old);
            var operations = ((org.apache.iceberg.HasTableOperations) table).operations();
            String uuid = operations.current().uuid();
            var identity = new org.pangrova.connector.api.metadata.table.TableIdentity(
                    "ICEBERG", uuid, table.location(), "schema-fingerprint");
            var wrong = new org.pangrova.connector.api.metadata.table.TableIdentity(
                    "ICEBERG", java.util.UUID.randomUUID().toString(), table.location(), "schema-fingerprint");
            var dataset = SnapshotPinOwner.forTrainingDataset("a".repeat(64));
            var index = new SnapshotPinOwner("index-other", 0, "attempt");
            var pins = new IcebergSnapshotPinProvider(catalog);
            pins.pinRetainedSnapshot("cat", "db", "training", token, dataset, identity);
            pins.pinRetainedSnapshot("cat", "db", "training", token, dataset, identity);
            pins.pinSnapshot("cat", "db", "training", token, index);
            table.refresh();
            table.newFastAppend().appendFile(DataFiles.builder(table.spec())
                    .withPath(table.location() + "/data/second.parquet").withFormat(FileFormat.PARQUET)
                    .withRecordCount(1).withFileSizeInBytes(32).build()).commit();
            pins.unpinSnapshot("cat", "db", "training", token, index);
            table.refresh();
            table.expireSnapshots().expireOlderThan(System.currentTimeMillis() + 1000)
                    .retainLast(1).cleanExpiredFiles(false).commit();
            table.refresh();
            assertThat(table.snapshot(old)).isNotNull();
            assertThat(pins.getPinnedSnapshots("cat", "db", "training")).contains(token);
            pins.validateRetainedSnapshot("cat", "db", "training", token, dataset, identity);
            assertThatThrownBy(() -> pins.unpinRetainedSnapshot(
                    "cat", "db", "training", token, dataset, wrong)).isInstanceOf(IllegalStateException.class);
            pins.validateRetainedSnapshot("cat", "db", "training", token, dataset, identity);
            pins.unpinRetainedSnapshot("cat", "db", "training", token, dataset, identity);
            pins.unpinRetainedSnapshot("cat", "db", "training", token, dataset, identity);
            table.refresh();
            table.expireSnapshots().expireOlderThan(System.currentTimeMillis() + 1000)
                    .retainLast(1).cleanExpiredFiles(false).commit();
            table.refresh();
            assertThat(table.snapshot(old)).isNull();
        }
    }

    @Test
    void scalarConstructionReleaseRequiresTheActualPhysicalOwnerOnIndependentTables() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
            var table = catalog.createTable(TableIdentifier.of("db", "items"), schema);
            var independent = catalog.createTable(TableIdentifier.of("db", "independent"), schema);
            table.newAppend().commit();
            independent.newAppend().commit();
            String token = Long.toString(table.currentSnapshot().snapshotId());
            var expected = new PhysicalSourceOwner(IcebergReadBinder.identity(table, null));
            var other = new PhysicalSourceOwner(IcebergReadBinder.identity(independent, null));
            var owner = new SnapshotPinOwner("scalar-index", 0, "attempt");
            var pins = new IcebergSnapshotPinProvider(catalog);
            pins.pinScalarSnapshot("cat", "db", "items", token, owner, expected);
            pins.pinScalarSnapshot("cat", "db", "items", token, owner, expected);
            pins.validateSnapshotPin("cat", "db", "items", token, owner);
            table.refresh();
            table.manageSnapshots().createTag("user_keep", table.currentSnapshot().snapshotId()).commit();

            assertThatThrownBy(() -> pins.unpinScalarSnapshot("cat", "db", "items", token, owner, other))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("incarnation changed");
            pins.validateSnapshotPin("cat", "db", "items", token, owner);
            pins.unpinScalarSnapshot("cat", "db", "items", token, owner, expected);
            pins.unpinScalarSnapshot("cat", "db", "items", token, owner, expected);
            assertThat(pins.getSnapshotPinsForIndex("cat", "db", "items", owner.indexId())).isEmpty();
            table.refresh();
            assertThat(table.refs()).containsKey("user_keep");
        }
    }

    @Test
    void droppedSourceMakesItsPinnedSnapshotUnavailable() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        var id = TableIdentifier.of("db", "items");
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(id, new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            var file = DataFiles.builder(table.spec()).withPath(table.location() + "/data/items.parquet")
                    .withFormat(FileFormat.PARQUET).withRecordCount(1).withFileSizeInBytes(32).build();
            table.newFastAppend().appendFile(file).commit();
            String token = Long.toString(table.currentSnapshot().snapshotId());
            var owner = new SnapshotPinOwner("index-1", 0, "attempt-1");
            var pins = new IcebergSnapshotPinProvider(catalog);
            pins.pinSnapshot("cat", "db", "items", token, owner);
            pins.validateSnapshotPin("cat", "db", "items", token, owner);

            assertThat(catalog.dropTable(id, false)).isTrue();

            assertThatThrownBy(() -> pins.validateSnapshotPin("cat", "db", "items", token, owner))
                    .isInstanceOfSatisfying(SnapshotExpiredException.class, expired ->
                            assertThat(expired.snapshotId()).isEqualTo(token))
                    .hasCauseInstanceOf(org.apache.iceberg.exceptions.NoSuchTableException.class);
        }
    }

    @Test
    void unknownTagsAreRetainedWithoutConferringOwnerIdentityAfterRestart() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        var id = TableIdentifier.of("db", "items");
        String token;
        var first = new SnapshotPinOwner("index-1", 0, "attempt-1");
        var second = new SnapshotPinOwner("index-1", 1, "attempt-2");
        String prefix = SnapshotPinTags.indexPrefix(first.indexId());
        String[] unknown;
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(id, new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            var file = DataFiles.builder(table.spec()).withPath(table.location() + "/data/items.parquet")
                    .withFormat(FileFormat.PARQUET).withRecordCount(1).withFileSizeInBytes(32).build();
            table.newFastAppend().appendFile(file).commit();
            long snapshot = table.currentSnapshot().snapshotId();
            token = Long.toString(snapshot);
            String canonical = SnapshotPinTags.forSnapshot(first.indexId(), first.generation(), first.attemptId(), token);
            unknown = new String[] {prefix, prefix + "_42", canonical.replace("_v3_", "_v2_"),
                    prefix + "_v2_0_YXR0ZW1wdC0x_" + Base64.getEncoder()
                            .encodeToString(token.getBytes(StandardCharsets.UTF_8))};
            var update = table.manageSnapshots();
            for (String name : unknown) {
                update.createTag(name, snapshot);
            }
            update.commit();
            var pins = new IcebergSnapshotPinProvider(catalog);
            assertThatThrownBy(() -> pins.validateSnapshotPin("cat", "db", "items", token, first))
                    .isInstanceOf(SnapshotExpiredException.class);
            pins.pinSnapshot("cat", "db", "items", token, first);
            pins.pinSnapshot("cat", "db", "items", token, first);
            pins.pinSnapshot("cat", "db", "items", token, second);
            table.refresh();
            assertThat(table.refs()).containsKey(canonical).containsKeys(unknown);
        }
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            var pins = new IcebergSnapshotPinProvider(catalog);
            var table = catalog.loadTable(id);
            pins.validateSnapshotPin("cat", "db", "items", token, first);
            pins.validateSnapshotPin("cat", "db", "items", token, second);
            assertThat(pins.getPinnedSnapshots("cat", "db", "items")).containsExactly(token);
            assertThatThrownBy(() -> pins.getSnapshotPinsForIndex("cat", "db", "items", first.indexId()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("requires reconciliation");
            pins.unpinSnapshot("cat", "db", "items", token, first);
            pins.unpinSnapshot("cat", "db", "items", token, first);
            pins.unpinSnapshot("cat", "db", "items", token, new SnapshotPinOwner(first.indexId(), 0, "legacy"));
            pins.validateSnapshotPin("cat", "db", "items", token, second);
            pins.unpinSnapshot("cat", "db", "items", token, second);
            table.refresh();
            assertThat(table.refs()).containsKeys(unknown)
                    .doesNotContainKey(SnapshotPinTags.forSnapshot(first.indexId(), 0, first.attemptId(), token))
                    .doesNotContainKey(SnapshotPinTags.forSnapshot(second.indexId(), 1, second.attemptId(), token));
            assertThat(pins.getPinnedSnapshots("cat", "db", "items")).containsExactly(token);
            assertThatThrownBy(() -> pins.getSnapshotPinsForIndex("cat", "db", "items", first.indexId()))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void canonicalTagWithDifferentPhysicalSnapshotCannotBeValidatedOrDetached() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        var id = TableIdentifier.of("db", "items");
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(id, new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            for (String name : java.util.List.of("first", "second")) {
                var file = DataFiles.builder(table.spec()).withPath(table.location() + "/data/" + name + ".parquet")
                        .withFormat(FileFormat.PARQUET).withRecordCount(1).withFileSizeInBytes(32).build();
                table.newFastAppend().appendFile(file).commit();
            }
            long current = table.currentSnapshot().snapshotId();
            String token = Long.toString(table.currentSnapshot().parentId());
            var owner = new SnapshotPinOwner("index-1", 0, "attempt-1");
            String conflicting = SnapshotPinTags.forSnapshot(owner.indexId(), 0, owner.attemptId(), token);
            table.manageSnapshots().createTag(conflicting, current).commit();
            var pins = new IcebergSnapshotPinProvider(catalog);
            assertThatThrownBy(() -> pins.validateSnapshotPin("cat", "db", "items", token, owner))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> pins.unpinSnapshot("cat", "db", "items", token, owner))
                    .isInstanceOf(IllegalStateException.class);
            table.refresh();
            assertThat(table.refs()).containsKey(conflicting);
            assertThat(table.refs().get(conflicting).snapshotId()).isEqualTo(current);
        }
    }

    @Test
    void tagSurvivesCatalogRestartAndUnpinsOnlyExactSnapshot() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        var id = TableIdentifier.of("db", "items");
        long snapshot;
        try (var first = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            first.createNamespace(Namespace.of("db"));
            var table = first.createTable(id, new Schema(
                    Types.NestedField.required(1, "id", Types.LongType.get())));
            var file = DataFiles.builder(table.spec())
                    .withPath(table.location() + "/data/items.parquet")
                    .withFormat(FileFormat.PARQUET).withRecordCount(1).withFileSizeInBytes(32).build();
            table.newFastAppend().appendFile(file).commit();
            snapshot = table.currentSnapshot().snapshotId();
            var pins = new IcebergSnapshotPinProvider(first);
            String token = Long.toString(snapshot);
            var owner = new SnapshotPinOwner("index-1", 0, "attempt-1");
            pins.pinSnapshot("cat", "db", "items", token, owner);
            pins.pinSnapshot("cat", "db", "items", token, owner);
            assertThat(pins.getPinnedSnapshots("cat", "db", "items")).containsExactly(token);
            assertThat(pins.getSnapshotPinsForIndex("cat", "db", "items", "index-1"))
                    .containsExactly(new SnapshotPinReference(token, owner));
        }
        try (var reopened = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            var pins = new IcebergSnapshotPinProvider(reopened);
            String token = Long.toString(snapshot);
            var owner = new SnapshotPinOwner("index-1", 0, "attempt-1");
            assertThat(pins.getPinnedSnapshots("cat", "db", "items")).containsExactly(token);
            pins.unpinSnapshot("cat", "db", "items", Long.toString(snapshot + 1), owner);
            assertThat(pins.getPinnedSnapshots("cat", "db", "items")).containsExactly(token);
            pins.unpinSnapshot("cat", "db", "items", token, owner);
            pins.unpinSnapshot("cat", "db", "items", token, owner);
            assertThat(pins.getPinnedSnapshots("cat", "db", "items")).isEmpty();
        }
    }

    @Test
    void exactOwnerNeitherValidatesNorRemovesLegacyPin() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"), new Schema(
                    Types.NestedField.required(1, "id", Types.LongType.get())));
            var file = DataFiles.builder(table.spec())
                    .withPath(table.location() + "/data/items.parquet")
                    .withFormat(FileFormat.PARQUET).withRecordCount(1).withFileSizeInBytes(32).build();
            table.newFastAppend().appendFile(file).commit();
            long snapshot = table.currentSnapshot().snapshotId();
            String token = Long.toString(snapshot);
            String legacyTag = SnapshotPinTags.indexPrefix("index-1");
            table.manageSnapshots().createTag(legacyTag, snapshot).commit();
            var pins = new IcebergSnapshotPinProvider(catalog);
            var owner = new SnapshotPinOwner("index-1", 0, "attempt-1");

            assertThatThrownBy(() -> pins.validateSnapshotPin("cat", "db", "items", token, owner))
                    .isInstanceOf(SnapshotExpiredException.class);
            pins.pinSnapshot("cat", "db", "items", token, owner);
            pins.unpinSnapshot("cat", "db", "items", token, owner);

            table.refresh();
            assertThat(table.refs().containsKey(legacyTag)).isTrue();
        }
    }

    @Test
    void absentSnapshotCannotBePinned() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            catalog.createTable(TableIdentifier.of("db", "items"), new Schema(
                    Types.NestedField.required(1, "id", Types.LongType.get())));
            var pins = new IcebergSnapshotPinProvider(catalog);
            assertThatThrownBy(() -> pins.pinSnapshot("cat", "db", "items", "42",
                    new SnapshotPinOwner("index-1", 0, "attempt-1")))
                    .isInstanceOf(SnapshotExpiredException.class);
        }
    }

    @Test
    void expirationChecksTheOriginalMaintenanceLeaseAtTheMetadataCommit() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "expiring"), new Schema(
                    Types.NestedField.required(1, "id", Types.LongType.get())));
            table.newAppend().commit();
            long retained = table.currentSnapshot().snapshotId();
            table.newAppend().commit();
            var base = ((org.apache.iceberg.HasTableOperations) table).operations().refresh();
            var original = new org.pangrova.connector.api.metadata.ConnectorMaintenanceRun(
                    java.util.UUID.randomUUID(), java.util.UUID.randomUUID(), "holder", 1,
                    IcebergReadBinder.currentVersion(base).token());
            var live = new java.util.concurrent.atomic.AtomicBoolean(true);
            var prepared = IcebergSnapshotExpiration.prepare(catalog, table, 1, System.currentTimeMillis() + 1000,
                    java.util.Optional.of(original), () -> {
                        if (!live.get()) throw new IllegalStateException("retired maintenance owner");
                    });
            live.set(false);
            assertThatThrownBy(prepared::commit).hasMessageContaining("retired maintenance owner");
            table.refresh();
            assertThat(table.snapshot(retained)).isNotNull();
            table.newAppend().commit();
            assertThatThrownBy(() -> IcebergSnapshotExpiration.prepare(catalog, table, 1,
                    System.currentTimeMillis() + 1000, java.util.Optional.of(original), () -> {}))
                    .hasMessageContaining("admitted table version");
        }
    }

    @Test
    void alteredOwnerCannotAuthorizeRetentionReleaseOrExpiration() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"), new Schema(
                    Types.NestedField.required(1, "id", Types.LongType.get())));
            table.newAppend().commit();
            long snapshot = table.currentSnapshot().snapshotId();
            String token = Long.toString(snapshot);
            var owner = new SnapshotPinOwner("index-1", 0, "attempt-1");
            String tag = SnapshotPinTags.forSnapshot(owner.indexId(), owner.generation(), owner.attemptId(), token);
            var pins = new IcebergSnapshotPinProvider(catalog);
            pins.pinSnapshot("cat", "db", "items", token, owner);
            table.refresh();
            table.newAppend().commit();
            long deadline = System.currentTimeMillis() + 1000;
            var prepared = IcebergSnapshotExpiration.prepare(catalog, table, 1, deadline);
            table.manageSnapshots().setMaxRefAgeMs(tag, 1L).commit();
            assertThatThrownBy(prepared::commit).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("metadata changed");
            assertThatThrownBy(() -> pins.pinSnapshot("cat", "db", "items", token, owner))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
            assertThatThrownBy(() -> pins.validateSnapshotPin("cat", "db", "items", token, owner))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
            assertThatThrownBy(() -> pins.unpinSnapshot("cat", "db", "items", token, owner))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
            assertThatThrownBy(() -> pins.getPinnedSnapshots("cat", "db", "items"))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
            assertThatThrownBy(() -> pins.getSnapshotPinsForIndex("cat", "db", "items", owner.indexId()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
            assertThatThrownBy(() -> IcebergSnapshotExpiration.preview(table, 1, deadline))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
            assertThatThrownBy(() -> IcebergSnapshotExpiration.commit(catalog, table, 1, deadline))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
            table.refresh();
            assertThat(table.snapshot(snapshot)).isNotNull();
            assertThat(table.refs().get(tag).maxRefAgeMs()).isEqualTo(1L);
            table.manageSnapshots().removeTag(tag).commit();
            table.manageSnapshots().createTag(tag, snapshot).commit();
            assertThatThrownBy(() -> pins.validateSnapshotPin("cat", "db", "items", token, owner))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
            table.manageSnapshots().removeTag(tag).commit();
            table.manageSnapshots().createBranch(tag, snapshot).commit();
            assertThatThrownBy(() -> pins.getPinnedSnapshots("cat", "db", "items"))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("differs");
            assertThatThrownBy(() -> pins.getSnapshotPinsForIndex("cat", "db", "items", owner.indexId()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("differs");
            assertThatThrownBy(() -> IcebergSnapshotExpiration.commit(catalog, table, 1, deadline))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("differs");
        }
    }

    @Test
    void replacementSnapshotKeepsOldRefUntilItsOwnRelease() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"), new Schema(
                    Types.NestedField.required(1, "id", Types.LongType.get())));
            var firstFile = DataFiles.builder(table.spec())
                    .withPath(table.location() + "/data/first.parquet")
                    .withFormat(FileFormat.PARQUET).withRecordCount(1).withFileSizeInBytes(32).build();
            table.newFastAppend().appendFile(firstFile).commit();
            long first = table.currentSnapshot().snapshotId();
            var pins = new IcebergSnapshotPinProvider(catalog);
            var firstOwner = new SnapshotPinOwner("index-1", 0, "attempt-1");
            var secondOwner = new SnapshotPinOwner("index-1", 1, "attempt-2");
            pins.pinSnapshot("cat", "db", "items", Long.toString(first), firstOwner);

            var secondFile = DataFiles.builder(table.spec())
                    .withPath(table.location() + "/data/second.parquet")
                    .withFormat(FileFormat.PARQUET).withRecordCount(1).withFileSizeInBytes(32).build();
            table.refresh();
            table.newRewrite().rewriteFiles(Set.of(firstFile), Set.of(secondFile)).commit();
            assertThat(table.currentSnapshot().operation()).isEqualTo(org.apache.iceberg.DataOperations.REPLACE);
            long second = table.currentSnapshot().snapshotId();
            pins.pinSnapshot("cat", "db", "items", Long.toString(second), secondOwner);
            long deadline = System.currentTimeMillis() + 1000;
            pins.unpinSnapshot("cat", "db", "items", Long.toString(first), secondOwner);
            assertThat(IcebergSnapshotExpiration.preview(table, 1, deadline)).isZero();
            assertThat(IcebergSnapshotExpiration.commit(catalog, table, 1, deadline)).isZero();
            table.refresh();
            assertThat(table.snapshot(first)).isNotNull();
            assertThat(pins.getSnapshotPinsForIndex("cat", "db", "items", "index-1"))
                    .containsExactlyInAnyOrder(
                            new SnapshotPinReference(Long.toString(first), firstOwner),
                            new SnapshotPinReference(Long.toString(second), secondOwner));

            pins.unpinSnapshot("cat", "db", "items", Long.toString(first), firstOwner);
            assertThat(IcebergSnapshotExpiration.preview(table, 1, deadline)).isOne();
            assertThat(IcebergSnapshotExpiration.commit(catalog, table, 1, deadline)).isOne();
            table.refresh();
            assertThat(table.snapshot(first)).isNull();
            pins.validateSnapshotPin("cat", "db", "items", Long.toString(second), secondOwner);
            assertThat(pins.getSnapshotPinsForIndex("cat", "db", "items", "index-1"))
                    .containsExactly(new SnapshotPinReference(Long.toString(second), secondOwner));
        }
    }
}
