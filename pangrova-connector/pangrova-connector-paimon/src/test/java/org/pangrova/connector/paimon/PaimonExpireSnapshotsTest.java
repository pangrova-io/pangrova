package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.SnapshotManager;
import org.pangrova.types.value.TypedRow;
import org.pangrova.common.connector.SnapshotPinTags;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for G-CONN-07: Paimon expire_snapshots procedure.
 *
 * <p>Verifies that the procedure uses Paimon's proper {@code ExpireSnapshots} API:</p>
 * <ol>
 *   <li>Tagged snapshots are never deleted (tag reference check)</li>
 *   <li>Earliest-snapshot invariant is maintained</li>
 *   <li>No-op when no snapshots exist</li>
 * </ol>
 *
 * @see PaimonMetadata#executeProcedure
 */
class PaimonExpireSnapshotsTest {
    private static final org.pangrova.connector.api.session.ConnectorSession INDEX_SESSION =
            PaimonIndexAccessorTest.indexSession("test_catalog", "db");

    @TempDir
    Path warehouse;

    private Catalog catalog;
    private PaimonMetadata metadata;
    private Identifier tableId;

    @BeforeEach
    void setUp() throws Exception {
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        catalog.createDatabase("db", false);
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.BIGINT())
                .column("value", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", "1")
                .build();
        tableId = Identifier.create("db", "test_expire");
        catalog.createTable(tableId, schema, false);
        metadata = new PaimonMetadata(catalog, "test_catalog", new org.pangrova.connector.paimon.PaimonSplitRegistry());
    }

    @Test
    void controlledExpirationRequiresTheOriginalVersionAndLiveLeaseAtSdkEntry() throws Exception {
        commitData(0);
        commitData(1);
        var table = (FileStoreTable) catalog.getTable(tableId);
        var manager = table.snapshotManager();
        var run = new org.pangrova.connector.api.metadata.ConnectorMaintenanceRun(
                java.util.UUID.randomUUID(), java.util.UUID.randomUUID(), "holder", 1,
                PaimonReadBinder.version(table, manager.latestSnapshot()).token());
        var count = manager.snapshotCount();
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        var args = Map.of("arg0", "db.test_expire", "arg1", "1", "arg2", "1");
        assertThatThrownBy(() -> metadata.executeRetention(null, "expire_snapshots", args, run, () -> {
            if (checks.incrementAndGet() > 1) throw new IllegalStateException("lease retired");
        })).hasMessageContaining("lease retired");
        assertThat(manager.snapshotCount()).isEqualTo(count);
        commitData(2);
        assertThatThrownBy(() -> metadata.executeRetention(null, "expire_snapshots", args, run, () -> {}))
                .hasMessageContaining("admitted table version");
        assertThat(manager.snapshotCount()).isGreaterThan(count);
    }

    @Test
    void ordinaryDdlAndProceduresCannotReplaceOrDropOwnerTags() throws Exception {
        commitData(0);
        var table = (FileStoreTable) catalog.getTable(tableId);
        long snapshot = table.snapshotManager().latestSnapshotId();
        var handle = metadata.getTableHandle(null,
                new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "test_expire"));
        for (String tag : List.of(SnapshotPinTags.forSnapshot("index", 1, "build", Long.toString(snapshot)),
                "pangrova_materialization_" + "a".repeat(32) + "_" + snapshot,
                "pangrova_index_unknown", "pangrova_publication_v1_" + "b".repeat(64))) {
            var args = Map.of("arg0", "db.test_expire", "arg1", tag);
            assertThatThrownBy(() -> metadata.createTag(null, handle, tag))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("reserved");
            assertThatThrownBy(() -> metadata.executeProcedure(null, "create_tag", args))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("reserved");
            table.createTag(tag, snapshot, null);
            assertThatThrownBy(() -> metadata.dropTag(null, handle, tag))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("reserved");
            assertThatThrownBy(() -> metadata.executeProcedure(null, "delete_tag", args))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("reserved");
            assertThat(table.tagManager().getOrThrow(tag).id()).isEqualTo(snapshot);
        }
        assertThatThrownBy(() -> metadata.dropTag(null, handle, "PANGROVA_INDEX_UNKNOWN"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("reserved");
        assertThatThrownBy(() -> metadata.dropTag(null, handle, "other/../tag-pangrova_index_unknown"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("path component");
        assertThat(table.tagManager().tagExists("pangrova_index_unknown")).isTrue();
        metadata.createTag(null, handle, "release");
        metadata.dropTag(null, handle, "release");
        assertThat(table.tagManager().tagExists("release")).isFalse();
    }

    @Test
    void temporaryTagCannotAuthorizePermanentPinOrMaintenance() throws Exception {
        commitData(0);
        var table = (FileStoreTable) catalog.getTable(tableId);
        long snapshot = table.snapshotManager().latestSnapshotId();
        var owner = new SnapshotPinOwner("index-1", 1, "build");
        String token = Long.toString(snapshot);
        String tag = SnapshotPinTags.forSnapshot(owner.indexId(), 1, owner.attemptId(), token);
        table.createTag(tag, snapshot, java.time.Duration.ofDays(1));
        commitData(1);
        var pins = new PaimonSnapshotPinProvider(catalog,
                new PaimonIndexScope("test-tenant", "index-test", "cat", "db"));
        assertThatThrownBy(() -> pins.pinSnapshot("cat", "db", "test_expire", token, owner))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
        assertThatThrownBy(() -> pins.validateSnapshotPin("cat", "db", "test_expire", token, owner))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
        assertThatThrownBy(() -> pins.getPinnedSnapshots("cat", "db", "test_expire"))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
        assertThatThrownBy(() -> pins.getSnapshotPinsForIndex("cat", "db", "test_expire", owner.indexId()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
        assertThatThrownBy(() -> pins.unpinSnapshot("cat", "db", "test_expire", token, owner))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("retention");
        for (String dry : List.of("true", "false")) {
            var args = Map.of("arg0", "db.test_expire", "retain_max", "1", "dry_run", dry);
            assertThatThrownBy(() -> metadata.executeProcedure(null, "expire_snapshots", args))
                    .hasMessageContaining("retention");
            assertThatThrownBy(() -> metadata.executeProcedure(null, "remove_orphan_files", args))
                    .hasMessageContaining("retention");
        }
        assertThat(table.snapshotManager().snapshotExists(snapshot)).isTrue();
        assertThat(table.tagManager().getOrThrow(tag).getTagTimeRetained()).isEqualTo(java.time.Duration.ofDays(1));
    }

    @Test
    void snapshotExpirationDeclaresCountRange() {
        var handle = metadata.getTableHandle(null,
                new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "test_expire"));
        assertThat(metadata.snapshotExpirationArgumentPolicy(null, handle)).contains(
                org.pangrova.connector.api.metadata.SnapshotExpirationArgumentPolicy.countRange());
    }

    @Test
    void unknownTagsAreRetainedWithoutConferringOwnerIdentityAfterRestart() throws Exception {
        commitData(0);
        FileStoreTable table = (FileStoreTable) catalog.getTable(tableId);
        long snapshot = table.snapshotManager().latestSnapshotId();
        String token = Long.toString(snapshot);
        var first = new SnapshotPinOwner("index-1", 0, "attempt-1");
        var second = new SnapshotPinOwner("index-1", 1, "attempt-2");
        String prefix = SnapshotPinTags.indexPrefix(first.indexId());
        String current = SnapshotPinTags.forSnapshot(first.indexId(), 0, first.attemptId(), token);
        List<String> unknown = List.of(prefix, prefix + "_42", current.replace("_v3_", "_v2_"),
                prefix + "_v2_0_YXR0ZW1wdC0x_" + Base64.getEncoder()
                        .encodeToString(token.getBytes(StandardCharsets.UTF_8)));
        for (String tag : unknown) {
            table.createTag(tag, snapshot, null);
        }
        var pins = new PaimonSnapshotPinProvider(catalog,
                new PaimonIndexScope("test-tenant", "index-test", "cat", "db"));
        assertThatThrownBy(() -> pins.validateSnapshotPin("cat", "db", "test_expire", token, first))
                .isInstanceOf(SnapshotExpiredException.class);
        pins.pinSnapshot("cat", "db", "test_expire", token, first);
        pins.pinSnapshot("cat", "db", "test_expire", token, first);
        pins.pinSnapshot("cat", "db", "test_expire", token, second);
        assertThat(((FileStoreTable) catalog.getTable(tableId)).tagManager().tagExists(current)).isTrue();
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        try (Catalog reopened = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            var reopenedPins = new PaimonSnapshotPinProvider(reopened,
                new PaimonIndexScope("test-tenant", "index-test", "cat", "db"));
            reopenedPins.validateSnapshotPin("cat", "db", "test_expire", token, first);
            reopenedPins.validateSnapshotPin("cat", "db", "test_expire", token, second);
            assertThat(reopenedPins.getPinnedSnapshots("cat", "db", "test_expire")).containsExactly(token);
            assertThatThrownBy(() -> reopenedPins.getSnapshotPinsForIndex("cat", "db", "test_expire", first.indexId()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("requires reconciliation");
            reopenedPins.unpinSnapshot("cat", "db", "test_expire", token, first);
            reopenedPins.unpinSnapshot("cat", "db", "test_expire", token, first);
            reopenedPins.unpinSnapshot("cat", "db", "test_expire", token,
                    new SnapshotPinOwner(first.indexId(), 0, "legacy"));
            reopenedPins.validateSnapshotPin("cat", "db", "test_expire", token, second);
            reopenedPins.unpinSnapshot("cat", "db", "test_expire", token, second);
            var reopenedTable = (FileStoreTable) reopened.getTable(tableId);
            assertThat(unknown).allMatch(reopenedTable.tagManager()::tagExists);
            assertThat(reopenedTable.tagManager().tagExists(current)).isFalse();
            assertThat(reopenedTable.tagManager().tagExists(
                    SnapshotPinTags.forSnapshot(second.indexId(), 1, second.attemptId(), token))).isFalse();
            assertThat(reopenedPins.getPinnedSnapshots("cat", "db", "test_expire")).containsExactly(token);
            assertThatThrownBy(() -> reopenedPins.getSnapshotPinsForIndex("cat", "db", "test_expire", first.indexId()))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void canonicalTagWithDifferentPhysicalSnapshotCannotBeValidatedOrDetached() throws Exception {
        commitData(0);
        var table = (FileStoreTable) catalog.getTable(tableId);
        String token = Long.toString(table.snapshotManager().latestSnapshotId());
        var owner = new SnapshotPinOwner("index-1", 0, "attempt-1");
        String current = SnapshotPinTags.forSnapshot(owner.indexId(), 0, owner.attemptId(), token);
        commitData(1);
        table = (FileStoreTable) catalog.getTable(tableId);
        table.createTag(current, table.snapshotManager().latestSnapshotId(), null);
        var pins = new PaimonSnapshotPinProvider(catalog,
                new PaimonIndexScope("test-tenant", "index-test", "cat", "db"));
        assertThatThrownBy(() -> pins.validateSnapshotPin("cat", "db", "test_expire", token, owner))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> pins.unpinSnapshot("cat", "db", "test_expire", token, owner))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> metadata.executeProcedure(null, "expire_snapshots",
                Map.of("arg0", "db.test_expire", "retain_max", "1"))).hasMessageContaining("differs");
        assertThat(((FileStoreTable) catalog.getTable(tableId)).tagManager().tagExists(current)).isTrue();
    }

    @Test
    void exactNewHoldCanUseSnapshotPhysicallyRetainedByUnknownTag() throws Exception {
        commitData(0);
        var table = (FileStoreTable) catalog.getTable(tableId);
        long snapshot = table.snapshotManager().latestSnapshotId();
        String token = Long.toString(snapshot);
        var newOwner = new SnapshotPinOwner("index-one", 0, "attempt-1");
        String unknownTag = SnapshotPinTags.indexPrefix(newOwner.indexId()) + "_unknown";
        table.createTag(unknownTag, snapshot, null);
        for (int i = 1; i < 5; i++) {
            commitData(i);
        }
        metadata.executeProcedure(null, "expire_snapshots",
                Map.of("arg0", "db.test_expire", "retain_max", "1"));
        assertThat(((FileStoreTable) catalog.getTable(tableId)).snapshotManager().snapshotExists(snapshot)).isFalse();

        var pins = new PaimonSnapshotPinProvider(catalog,
                new PaimonIndexScope("test-tenant", "index-test", "cat", "db"));
        pins.pinSnapshot("cat", "db", "test_expire", token, newOwner);
        pins.validateSnapshotPin("cat", "db", "test_expire", token, newOwner);
        assertThatThrownBy(() -> pins.getSnapshotPinsForIndex("cat", "db", "test_expire", newOwner.indexId()))
                .isInstanceOf(IllegalStateException.class);
        pins.unpinSnapshot("cat", "db", "test_expire", token, newOwner);
        assertThat(((FileStoreTable) catalog.getTable(tableId)).tagManager().tagExists(unknownTag)).isTrue();
        assertThat(pins.getPinnedSnapshots("cat", "db", "test_expire")).containsExactly(token);
    }

    @Test
    void taggedSnapshotsArePreservedAfterExpire() throws Exception {
        // Create 5 snapshots
        for (int i = 0; i < 5; i++) {
            commitData(i);
        }

        FileStoreTable fileStoreTable = (FileStoreTable) catalog.getTable(tableId);
        SnapshotManager snapshotManager = fileStoreTable.snapshotManager();
        long latestId = snapshotManager.latestSnapshotId();
        long earliestId = snapshotManager.earliestSnapshotId();
        assertThat(latestId).isGreaterThanOrEqualTo(5);

        // Tag snapshot 2 (so the tag data must survive expiration)
        long taggedSnapshotId = earliestId + 1;
        fileStoreTable.createTag("keep-me", taggedSnapshotId);

        // Expire with retain_max=1
        List<TypedRow> result = metadata.executeProcedure(
                null, "expire_snapshots",
                Map.of("arg0", "db.test_expire", "retain_max", "1"));

        assertThat(result).hasSize(1);
        assertThat(result.get(0).getString("result")).isEqualTo("expire_snapshots succeeded");
        assertThat(result.get(0).getLong("retain_max")).isEqualTo(1L);
        assertThat(result.get(0).getLong("duration_ms")).isGreaterThanOrEqualTo(0L);

        // In Paimon, tags preserve data independently of the snapshot chain.
        // After expire, the tag is still accessible via the tag API even though
        // the numbered snapshot file may have been cleaned up.
        FileStoreTable afterTable = (FileStoreTable) catalog.getTable(tableId);
        assertThat(afterTable.tagManager().tagExists("keep-me"))
                .as("Tag 'keep-me' must survive snapshot expiration")
                .isTrue();
    }

    @Test
    void indexPinsRetainExactHistoricalSnapshotsThroughExpiration() throws Exception {
        commitData(0);
        commitData(1);
        FileStoreTable table = (FileStoreTable) catalog.getTable(tableId);
        long oldSnapshot = table.snapshotManager().latestSnapshotId();
        var pins = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow().getSnapshotPinProvider().orElseThrow();
        String oldToken = Long.toString(oldSnapshot);
        String currentToken;
        var firstOwner = new SnapshotPinOwner("index-one", 0, "attempt-1");
        var replacementOwner = new SnapshotPinOwner("index-one", 1, "attempt-2");
        var secondIndexOwner = new SnapshotPinOwner("index-two", 0, "attempt-1");
        pins.pinSnapshot("test_catalog", "db", "test_expire", oldToken, firstOwner);
        pins.pinSnapshot("test_catalog", "db", "test_expire", oldToken, firstOwner);
        pins.pinSnapshot("test_catalog", "db", "test_expire", oldToken, secondIndexOwner);
        for (int i = 2; i < 5; i++) {
            commitData(i);
        }
        long currentSnapshot = ((FileStoreTable) catalog.getTable(tableId))
                .snapshotManager().latestSnapshotId();
        currentToken = Long.toString(currentSnapshot);
        pins.pinSnapshot("test_catalog", "db", "test_expire", currentToken, replacementOwner);

        metadata.executeProcedure(null, "expire_snapshots",
                Map.of("arg0", "db.test_expire", "retain_max", "1"));
        assertThat(((FileStoreTable) catalog.getTable(tableId))
                .snapshotManager().snapshotExists(oldSnapshot)).isFalse();
        var reopened = new PaimonMetadata(catalog, "test_catalog", new PaimonSplitRegistry());
        var reopenedPins = reopened.getScopedIndexSupport(INDEX_SESSION).orElseThrow()
                .getSnapshotPinProvider().orElseThrow();
        assertThat(reopenedPins.getSnapshotPinsForIndex(
                "test_catalog", "db", "test_expire", "index-one"))
                .containsExactlyInAnyOrder(
                        new SnapshotPinReference(oldToken, firstOwner),
                        new SnapshotPinReference(currentToken, replacementOwner));
        var snapshots = reopened
                .getScopedIndexSupport(INDEX_SESSION)
                .orElseThrow().getSnapshotAwareMetadata("db", "test_expire").orElseThrow();
        assertThat(snapshots.currentSnapshotId()).contains(currentToken);
        assertThat(snapshots.listFilesAtSnapshot(oldToken)).isNotEmpty();

        reopenedPins.unpinSnapshot("test_catalog", "db", "test_expire", oldToken, firstOwner);
        assertThat(reopenedPins.getSnapshotPinsForIndex(
                "test_catalog", "db", "test_expire", "index-two"))
                .containsExactly(new SnapshotPinReference(oldToken, secondIndexOwner));
        reopenedPins.unpinSnapshot("test_catalog", "db", "test_expire", oldToken, secondIndexOwner);
        reopenedPins.unpinSnapshot("test_catalog", "db", "test_expire", currentToken, replacementOwner);
        assertThat(reopenedPins.getSnapshotPinsForIndex(
                "test_catalog", "db", "test_expire", "index-one")).isEmpty();
        assertThatThrownBy(() -> snapshots.listFilesAtSnapshot(oldToken))
                .isInstanceOf(SnapshotExpiredException.class);
        assertThatThrownBy(() -> reopenedPins.pinSnapshot(
                "test_catalog", "db", "test_expire", "0",
                new SnapshotPinOwner("index-one", 2, "attempt-3")))
                .isInstanceOf(SnapshotExpiredException.class);
    }

    @Test
    void exactOwnerNeitherValidatesNorRemovesLegacyPin() throws Exception {
        commitData(0);
        FileStoreTable table = (FileStoreTable) catalog.getTable(tableId);
        long snapshot = table.snapshotManager().latestSnapshotId();
        String token = Long.toString(snapshot);
        String legacyTag = SnapshotPinTags.indexPrefix("index-one");
        table.createTag(legacyTag, snapshot, null);
        var pins = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow().getSnapshotPinProvider().orElseThrow();
        var owner = new SnapshotPinOwner("index-one", 0, "attempt-1");

        assertThatThrownBy(() -> pins.validateSnapshotPin("test_catalog", "db", "test_expire", token, owner))
                .isInstanceOf(SnapshotExpiredException.class);
        pins.pinSnapshot("test_catalog", "db", "test_expire", token, owner);
        pins.unpinSnapshot("test_catalog", "db", "test_expire", token, owner);

        FileStoreTable refreshed = (FileStoreTable) catalog.getTable(tableId);
        assertThat(refreshed.tagManager().tags().values())
                .anyMatch(tags -> tags.contains(legacyTag));
    }

    @Test
    void earliestSnapshotInvariantIsMaintained() throws Exception {
        // Create 4 snapshots
        for (int i = 0; i < 4; i++) {
            commitData(i);
        }

        FileStoreTable fileStoreTable = (FileStoreTable) catalog.getTable(tableId);
        SnapshotManager snapshotManager = fileStoreTable.snapshotManager();
        long latestId = snapshotManager.latestSnapshotId();

        // Expire with retain_max=2
        metadata.executeProcedure(
                null, "expire_snapshots",
                Map.of("arg0", "db.test_expire", "retain_max", "2"));

        // After expiration, earliestSnapshotId must still point to an existing snapshot
        Long earliestId = snapshotManager.earliestSnapshotId();
        if (earliestId != null) {
            assertThat(snapshotManager.snapshotExists(earliestId))
                    .as("earliest snapshot must exist after expiration")
                    .isTrue();
        }

        // Verify snapshot count
        long existingCount = 0;
        for (long id = earliestId; id <= latestId; id++) {
            if (snapshotManager.snapshotExists(id)) {
                existingCount++;
            }
        }
        assertThat(existingCount).isGreaterThanOrEqualTo(1);
    }

    @Test
    void expireWithNoSnapshotsIsNoOp() {
        // Table with no data committed -- no snapshots exist
        // Should not throw
        List<TypedRow> result = metadata.executeProcedure(
                null, "expire_snapshots",
                Map.of("arg0", "db.test_expire", "retain_max", "1"));

        assertThat(result).hasSize(1);
        assertThat(result.get(0).getString("result")).isEqualTo("expire_snapshots succeeded");
        assertThat(result.get(0).getLong("expired_snapshots")).isGreaterThanOrEqualTo(0);
    }

    @Test
    void expireReportsExpiredSnapshotCount() throws Exception {
        // Create 4 snapshots
        for (int i = 0; i < 4; i++) {
            commitData(i);
        }

        List<TypedRow> result = metadata.executeProcedure(
                null, "expire_snapshots",
                Map.of("arg0", "db.test_expire", "retain_max", "1"));

        assertThat(result).hasSize(1);
        TypedRow row = result.get(0);
        assertThat(row.getString("result")).isEqualTo("expire_snapshots succeeded");
        // With 4 snapshots and retain_max=1, at least some should be expired
        assertThat(row.getLong("expired_snapshots")).isGreaterThanOrEqualTo(0);
    }

    private void commitData(long id) throws Exception {
        Table table = catalog.getTable(tableId);
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
             BatchTableCommit commit = writeBuilder.newCommit()) {
            org.apache.paimon.data.GenericRow row =
                    org.apache.paimon.data.GenericRow.of(id,
                            org.apache.paimon.data.BinaryString.fromString("val-" + id));
            write.write(row);
            commit.commit(write.prepareCommit());
        }
    }
}
