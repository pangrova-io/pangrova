package org.pangrova.coordinator.indexing.lifecycle.gc;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.testing.testkit.LocalFileSystemAccessor;
import org.pangrova.indexing.storage.IndexStorageManager;
import org.pangrova.indexing.storage.IndexStorageLayout;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import org.pangrova.persistence.indexing.api.enums.MappingRetirementState;

/**
 * Verifies index versioning with generation fencing in GC:
 * GC keeps generation N-1 (rollback), deletes generation N-2 and older.
 */
@DisplayName("Index GC Generation Fencing")
class IndexGcGenerationFencingTest {

    @TempDir Path files;
    private IndexGarbageCollector gc;

    @AfterEach
    void tearDown() {
        if (gc != null) {
            gc.close();
        }
    }

    @Test
    @DisplayName("GC skips mappings from current generation (N)")
    void gcSkipsCurrentGeneration() {
        var store = new GenerationTrackingStore();
        // Index at generation 3
        IndexDescriptor descriptor = buildDescriptor("idx-1", 3, IndexState.READY);
        store.addDescriptor(descriptor);
        // Mapping at generation 3 (current) — should be skipped
        store.addStaleMapping(buildMapping("idx-1", "/data/f1.parquet", "/idx/f1.idx", 3));

        gc = buildGc(store);
        GcResult result = gc.runGc();

        assertThat(result.orphanedCount()).isZero();
        assertThat(store.removedMappings).isEmpty();
    }

    @Test
    @DisplayName("GC skips mappings from generation N-1 (rollback)")
    void gcSkipsRollbackGeneration() {
        var store = new GenerationTrackingStore();
        // Index at generation 3
        IndexDescriptor descriptor = buildDescriptor("idx-1", 3, IndexState.READY);
        store.addDescriptor(descriptor);
        // Mapping at generation 2 (N-1) — should be kept for rollback
        store.addStaleMapping(buildMapping("idx-1", "/data/f2.parquet", "/idx/f2.idx", 2));

        gc = buildGc(store);
        GcResult result = gc.runGc();

        assertThat(result.orphanedCount()).isZero();
        assertThat(store.removedMappings).isEmpty();
    }

    @Test
    @DisplayName("GC deletes mappings from generation N-2 and older")
    void gcDeletesOldGenerations() {
        var store = new GenerationTrackingStore();
        // Index at generation 3
        IndexDescriptor descriptor = buildDescriptor("idx-1", 3, IndexState.READY);
        store.addDescriptor(descriptor);
        // Mapping at generation 1 (N-2) — should be deleted
        store.addStaleMapping(buildMapping("idx-1", "/data/old.parquet", "/idx/old.idx", 1));

        gc = buildGc(store);
        GcResult result = gc.runGc();

        assertThat(result.orphanedCount()).isEqualTo(1);
        assertThat(store.removedMappings).hasSize(1);
        assertThat(store.removedMappings.get(0)).isEqualTo("idx-1:/data/old.parquet");
    }

    @Test
    @DisplayName("GC deletes generation 0 when current is 3")
    void gcDeletesVeryOldGeneration() {
        var store = new GenerationTrackingStore();
        IndexDescriptor descriptor = buildDescriptor("idx-1", 3, IndexState.READY);
        store.addDescriptor(descriptor);
        // Generation 0 — well below N-2 threshold
        store.addStaleMapping(buildMapping("idx-1", "/data/ancient.parquet", "/idx/ancient.idx", 0));

        gc = buildGc(store);
        GcResult result = gc.runGc();

        assertThat(result.orphanedCount()).isEqualTo(1);
        assertThat(store.removedMappings).contains("idx-1:/data/ancient.parquet");
    }

    @Test
    @DisplayName("GC skips BUILDING state indexes regardless of generation")
    void gcSkipsBuildingState() {
        var store = new GenerationTrackingStore();
        IndexDescriptor descriptor = buildDescriptor("idx-1", 3, IndexState.BUILDING);
        store.addDescriptor(descriptor);
        // Old generation but BUILDING — should be skipped
        store.addStaleMapping(buildMapping("idx-1", "/data/building.parquet", "/idx/building.idx", 0));

        gc = buildGc(store);
        GcResult result = gc.runGc();

        assertThat(result.orphanedCount()).isZero();
        assertThat(store.removedMappings).isEmpty();
    }

    @Test
    @DisplayName("Mixed generations: only N-2 and older are deleted")
    void gcMixedGenerations() {
        var store = new GenerationTrackingStore();
        IndexDescriptor descriptor = buildDescriptor("idx-1", 4, IndexState.READY);
        store.addDescriptor(descriptor);

        // Gen 4 (current) — keep
        store.addStaleMapping(buildMapping("idx-1", "/data/gen4.parquet", "/idx/gen4.idx", 4));
        // Gen 3 (N-1) — keep for rollback
        store.addStaleMapping(buildMapping("idx-1", "/data/gen3.parquet", "/idx/gen3.idx", 3));
        // Gen 2 (N-2) — delete
        store.addStaleMapping(buildMapping("idx-1", "/data/gen2.parquet", "/idx/gen2.idx", 2));
        // Gen 1 (N-3) — delete
        store.addStaleMapping(buildMapping("idx-1", "/data/gen1.parquet", "/idx/gen1.idx", 1));

        gc = buildGc(store);
        GcResult result = gc.runGc();

        assertThat(result.orphanedCount()).isEqualTo(2);
        assertThat(store.removedMappings)
                .containsExactlyInAnyOrder("idx-1:/data/gen2.parquet", "idx-1:/data/gen1.parquet");
    }

    @Test
    void oldGenerationDeletionPreservesCurrentFileForSameSource() throws Exception {
        var store = new GenerationTrackingStore();
        var descriptor = buildDescriptor("idx-1", 3, IndexState.READY);
        store.addDescriptor(descriptor);
        var layout = new IndexStorageLayout(files.toString());
        Path old = Path.of(layout.indexFilePath(descriptor.withGeneration(1, descriptor.updatedAt()),
                UUID.randomUUID(), "/data/same.parquet"));
        Path current = Path.of(layout.indexFilePath(descriptor, UUID.randomUUID(), "/data/same.parquet"));
        Files.createDirectories(old.getParent());
        Files.createDirectories(current.getParent());
        Files.writeString(old, "old");
        Files.writeString(current, "current");
        store.addStaleMapping(buildMapping("idx-1", "/data/same.parquet", old.toString(), 1));
        store.addStaleMapping(buildMapping("idx-1", "/data/same.parquet", current.toString(), 3));
        gc = buildGc(store);

        assertThat(gc.runGc().orphanedCount()).isEqualTo(1);
        assertThat(Files.exists(old)).isFalse();
        assertThat(Files.readString(current)).isEqualTo("current");
        assertThat(store.getIndexFileMappings("idx-1"))
                .extracting(IndexFileMapping::generation).containsExactly(3);
    }

    @Test
    void legacySharedPathIsNeverDeletedWhileCurrentGenerationUsesIt() throws Exception {
        var store = new GenerationTrackingStore();
        store.addDescriptor(buildDescriptor("idx-1", 3, IndexState.READY));
        Path shared = Files.writeString(files.resolve("v1-shared.idx"), "serving");
        store.addStaleMapping(buildMapping("idx-1", "/data/same.parquet", shared.toString(), 1));
        store.addStaleMapping(buildMapping("idx-1", "/data/same.parquet", shared.toString(), 3));
        gc = buildGc(store);

        assertThat(gc.runGc().orphanedCount()).isEqualTo(1);
        assertThat(Files.readString(shared)).isEqualTo("serving");
        assertThat(store.getIndexFileMappings("idx-1"))
                .extracting(IndexFileMapping::generation).containsExactly(3);
    }

    @Test
    void removesAnIndexCohortWithoutReloadingAllItsMappingsPerOrphan() throws Exception {
        var store = new GenerationTrackingStore();
        var descriptor = buildDescriptor("idx-1", 4, IndexState.READY);
        store.addDescriptor(descriptor);
        var layout = new IndexStorageLayout(files.toString());
        Path current = Path.of(layout.indexFilePath(descriptor, UUID.randomUUID(), "/data/current.parquet"));
        Files.createDirectories(current.getParent());
        Files.writeString(current, "serving");
        store.addStaleMapping(buildMapping("idx-1", "/data/current.parquet", current.toString(), 4));
        var obsolete = new ArrayList<Path>();
        UUID attempt = UUID.randomUUID();
        for (int index = 0; index < 100; index++) {
            String source = "/data/orphan-" + index + ".parquet";
            Path file = Path.of(layout.indexFilePath(descriptor.withGeneration(2, descriptor.updatedAt()),
                    attempt, source));
            Files.createDirectories(file.getParent());
            Files.writeString(file, "obsolete");
            obsolete.add(file);
            store.addStaleMapping(buildMapping("idx-1", source, file.toString(), 2));
        }
        gc = buildGc(store);

        GcResult result = gc.runGc();
        assertThat(result.orphanedCount()).isEqualTo(100);
        assertThat(result.mappedArtifactsReclaimed()).isEqualTo(100);
        assertThat(result.scalarArtifactsReclaimed()).isZero();
        assertThat(obsolete).noneMatch(Files::exists);
        assertThat(Files.readString(current)).isEqualTo("serving");
        assertThat(store.mappingReadCalls).as("complete index mapping reloads").isZero();
    }

    @Test
    void stateFenceFailureKeepsMappingAndNeverDeletesTheFile() throws Exception {
        var store = new GenerationTrackingStore();
        store.addDescriptor(buildDescriptor("idx-1", 3, IndexState.READY));
        Path file = Files.writeString(files.resolve("fenced.idx"), "keep");
        store.addStaleMapping(buildMapping("idx-1", "/data/fenced.parquet", file.toString(), 1));
        store.rejectMappingRemoval = true;
        gc = buildGc(store);

        assertThat(gc.runGc().orphanedCount()).isZero();
        assertThat(Files.readString(file)).isEqualTo("keep");
        assertThat(store.getIndexFileMappings("idx-1")).hasSize(1);
    }

    @Test
    void failedFileDeletionStillFencesStaleMapping() {
        var store = new GenerationTrackingStore();
        store.addDescriptor(buildDescriptor("idx-1", 3, IndexState.READY));
        store.addStaleMapping(buildMapping("idx-1", "/data/leaked.parquet", "/idx/leaked.idx", 1));
        var config = new IndexingConfig("/tmp/test-gc-gen", false, null, null);
        gc = new IndexGarbageCollector(new IndexGcContext(store, new IndexStorageManager(),
                descriptor -> new FailingDeleteAccessor(), config, null), null);

        assertThat(gc.runGc().orphanedCount()).isEqualTo(1);
        assertThat(store.getIndexFileMappings("idx-1")).isEmpty();
    }

    @Test
    void mappingWindowAdvancesPastProtectedPagesAndResumes() {
        var store = new GenerationTrackingStore();
        store.addDescriptor(buildDescriptor("idx-1", 3, IndexState.READY));
        int window = IndexGarbageCollector.MAPPING_PAGE_SIZE * IndexGarbageCollector.MAX_MAPPING_PAGES_PER_RUN;
        for (int i = 0; i < window; i++) {
            store.addStaleMapping(buildMapping("idx-1", "/protected/" + i, "/protected/index", 3));
        }
        store.addStaleMapping(buildMapping("idx-1", "/obsolete", "/obsolete/index", 1));
        gc = buildGc(store);

        GcResult first = gc.runGc();
        assertThat(first.mappingPagesVisited()).isEqualTo(IndexGarbageCollector.MAX_MAPPING_PAGES_PER_RUN);
        assertThat(first.mappingRowsVisited()).isEqualTo(window);
        assertThat(first.orphanedCount()).isZero();
        assertThat(store.mappingLastId).isEqualTo(window);

        GcResult next = gc.runGc();
        assertThat(next.mappingPagesVisited()).isEqualTo(1);
        assertThat(next.mappingRowsVisited()).isEqualTo(1);
        assertThat(next.orphanedCount()).isEqualTo(1);
        assertThat(store.removedMappings).containsExactly("idx-1:/obsolete");
        assertThat(store.mappingLastId).isZero();
        assertThat(store.getIndexFileMappings("idx-1")).hasSize(window);
    }

    @Test
    void droppedSweepResumesDurableCursorAfterBoundedPageWindow() {
        var store = new GenerationTrackingStore();
        Instant old = Instant.now().minusSeconds(172800);
        int count = 1705;
        for (int i = 0; i < count; i++) {
            String id = "dropped-" + String.format(java.util.Locale.ROOT, "%04d", i);
            store.addDescriptor(new IndexDescriptor(id, id, "cat", "sch", "tbl", List.of("col1"),
                    IndexType.BITMAP, Map.of(), IndexState.DROPPED, null, 0, null, null,
                    old, old, "default"));
        }
        gc = buildGc(store);

        GcResult first = gc.runGc();
        assertThat(first.droppedPagesVisited()).isEqualTo(IndexGarbageCollector.MAX_DROPPED_PAGES_PER_RUN);
        assertThat(first.purgedCount()).isEqualTo(1600);
        assertThat(store.sweepLastIndexId).isEqualTo("dropped-1599");
        assertThat(store.sweepUpperIndexId).isEqualTo("dropped-1704");

        GcResult next = gc.runGc();
        assertThat(next.droppedPagesVisited()).isEqualTo(2);
        assertThat(next.purgedCount()).isEqualTo(105);
        assertThat(store.findIndexesByState(IndexState.DROPPED)).isEmpty();
        assertThat(store.purgedIndexes).hasSize(count).doesNotHaveDuplicates();
        assertThat(store.sweepLastIndexId).isNull();
        assertThat(store.sweepUpperIndexId).isNull();
    }

    @Test
    void droppedDescriptorWaitsForEveryBoundedMappingPageAndPhysicalReceipt() throws Exception {
        var store = new GenerationTrackingStore();
        Instant old = Instant.now().minusSeconds(172800);
        var descriptor = new IndexDescriptor("idx-large", "idx-large", "cat", "sch", "tbl", List.of("col1"),
                IndexType.BITMAP, Map.of(), IndexState.DROPPED, null, 0, null, null,
                old, old, "default");
        store.addDescriptor(descriptor);
        var layout = new IndexStorageLayout(files.toString());
        int count = IndexGarbageCollector.DROPPED_MAPPING_PAGE_SIZE + 1;
        List<Path> artifacts = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String source = "/data/file-" + String.format(java.util.Locale.ROOT, "%04d", i);
            Path path = Path.of(layout.indexFilePath(descriptor, UUID.randomUUID(), source));
            Files.createDirectories(path.getParent());
            Files.writeString(path, "index");
            artifacts.add(path);
            store.addStaleMapping(buildMapping(descriptor.indexId(), source, path.toString(), 0));
        }
        gc = buildGc(store);

        GcResult first = gc.runGc();
        assertThat(first.dropped().mappingsRetired()).isEqualTo(count - 1);
        assertThat(first.dropped().deferredCount()).isEqualTo(1);
        assertThat(first.purgedCount()).isZero();
        assertThat(store.getIndexFileMappings(descriptor.indexId())).hasSize(1);
        assertThat(artifacts).allMatch(Files::exists);

        GcResult second = gc.runGc();
        assertThat(second.mappedArtifactsReclaimed()).isEqualTo(count - 1);
        assertThat(second.dropped().mappingsRetired()).isEqualTo(1);
        assertThat(second.dropped().deferredCount()).isEqualTo(1);
        assertThat(second.purgedCount()).isZero();
        assertThat(store.findIndex(descriptor.indexId())).isPresent();
        assertThat(artifacts.get(count - 1)).exists();

        GcResult last = gc.runGc();
        assertThat(last.mappedArtifactsReclaimed()).isEqualTo(1);
        assertThat(last.purgedCount()).isEqualTo(1);
        assertThat(store.findIndex(descriptor.indexId())).isEmpty();
        assertThat(artifacts).noneMatch(Files::exists);
        assertThat(store.purgedIndexes).containsExactly(descriptor.indexId());
    }

    @Test
    void droppedNativeIndexKeepsSourcePinWhileOriginalVersionReceiptsRemain() {
        var store = new GenerationTrackingStore();
        var droppedAt = Instant.now().minusSeconds(172800);
        var descriptor = new IndexDescriptor(
                "idx-native-held", "native-held", "cat", "sch", "tbl", List.of("col1"),
                IndexType.BITMAP, Map.of(), IndexState.DROPPED, null, 0,
                "42", "42", droppedAt, droppedAt, "default");
        store.addDescriptor(descriptor);
        store.nativeRetirementPending = true;
        var pin = new RetryablePinProvider();
        pin.fail = false;
        gc = buildGc(store, pin);

        var pending = gc.runGc();
        assertThat(pending.purgedCount()).isZero();
        assertThat(pending.dropped().deferredCount()).isEqualTo(1);
        assertThat(pin.unpins).isZero();
        assertThat(store.findIndex(descriptor.indexId())).contains(descriptor);

        store.nativeRetirementPending = false;
        assertThat(gc.runGc().purgedCount()).isEqualTo(1);
        assertThat(pin.unpins).isEqualTo(1);
        assertThat(store.findIndex(descriptor.indexId())).isEmpty();
    }

    @Test
    void failedSnapshotUnpinKeepsDroppedIndexForRetry() {
        var store = new GenerationTrackingStore();
        store.addDescriptor(new IndexDescriptor(
                "idx-pinned", "test-index", "cat", "sch", "tbl", List.of("col1"),
                IndexType.BITMAP, Map.of(), IndexState.DROPPED, null, 0,
                "42", "42", Instant.now().minusSeconds(172800),
                Instant.now().minusSeconds(172800), "default"));
        var pin = new RetryablePinProvider();
        gc = buildGc(store, pin);

        GcResult failed = gc.runGc();
        assertThat(failed.purgedCount()).isZero();
        assertThat(failed.dropped().failedCount()).isEqualTo(1);
        assertThat(failed.dropped().deferredCount()).isZero();
        assertThat(store.purgedIndexes).isEmpty();

        pin.fail = false;
        assertThat(gc.runGc().purgedCount()).isEqualTo(1);
        assertThat(store.purgedIndexes).containsExactly("idx-pinned");
        assertThat(pin.unpins).isEqualTo(2);
    }

    @Test
    void failedFileDeletionKeepsDroppedIndexForRetry() {
        var store = new GenerationTrackingStore();
        var descriptor = new IndexDescriptor(
                "idx-delete", "test-index", "cat", "sch", "tbl", List.of("col1"),
                IndexType.BITMAP, Map.of(), IndexState.DROPPED, null, 0,
                null, null, Instant.now().minusSeconds(172800),
                Instant.now().minusSeconds(172800), "default");
        store.addDescriptor(descriptor);
        String path = new IndexStorageLayout(files.toString()).indexFilePath(
                descriptor, UUID.randomUUID(), "/data/old.parquet");
        store.addStaleMapping(buildMapping("idx-delete", "/data/old.parquet", path, 0));
        gc = new IndexGarbageCollector(new IndexGcContext(
                store, new IndexStorageManager(), ignored -> {
                    throw new IllegalStateException("storage unavailable");
                }, new IndexingConfig(files.toString(), false, null, null), null), null);

        assertThat(gc.runGc().purgedCount()).isZero();
        assertThat(store.getIndexFileMappings("idx-delete")).isEmpty();
        assertThat(store.hasPendingMappedArtifactRetirements("idx-delete")).isTrue();
        assertThat(gc.runGc().purgedCount()).isZero();
        assertThat(store.purgedIndexes).isEmpty();
        assertThat(store.findIndex("idx-delete")).isPresent();
    }

    // ── Helpers ──

    private IndexGarbageCollector buildGc(GenerationTrackingStore store) {
        return buildGc(store, null);
    }

    private IndexGarbageCollector buildGc(GenerationTrackingStore store, SnapshotPinProvider pin) {
        var config = new IndexingConfig(files.toString(), false, null, null);
        var deps = new IndexGcContext(store, new IndexStorageManager(),
                descriptor -> new LocalFileSystemAccessor(), config, pin);
        return new IndexGarbageCollector(deps, null);
    }

    private static final class RetryablePinProvider implements SnapshotPinProvider {
        private boolean fail = true;
        private int unpins;

        @Override public void pinSnapshot(String catalog, String schema, String table,
                                          String snapshot, SnapshotPinOwner owner) {}
        @Override public void unpinSnapshot(String catalog, String schema, String table,
                                            String snapshot, SnapshotPinOwner owner) {
            unpins++;
            if (fail) throw new IllegalStateException("pin store unavailable");
        }
        @Override public void validateSnapshotPin(String catalog, String schema, String table,
                                                  String snapshot, SnapshotPinOwner owner) {}
        @Override public List<String> getPinnedSnapshots(String catalog, String schema, String table) {
            return List.of();
        }
        @Override public List<SnapshotPinReference> getSnapshotPinsForIndex(
                String catalog, String schema, String table, String indexId) {
            return List.of(new SnapshotPinReference("42",
                    new SnapshotPinOwner(indexId, 0, "legacy")));
        }
    }

    private static ConnectorAccessorResolver buildResolver() {
        var persistence = new StubCatalogDeployments();
        var registry = new CatalogRegistry(memoryTableStores(), persistence, desc -> null, null, null);
        registry.initialize();
        return new ConnectorAccessorResolver(registry);
    }

    private static IndexDescriptor buildDescriptor(String indexId, int generation, IndexState state) {
        return new IndexDescriptor(
                indexId, "test-index", "cat", "sch", "tbl",
                List.of("col1"), IndexType.BITMAP, Map.of(),
                state, null, generation, null, null,
                Instant.now().minusSeconds(3600), Instant.now(), "default");
    }

    private static IndexFileMapping buildMapping(String indexId, String dataFile,
                                                  String indexFile, int generation) {
        return new IndexFileMapping(
                indexId, dataFile, indexFile,
                100L, 1024L, "a".repeat(64), generation, "snap-1", 1L,
                Instant.now().minusSeconds(172800), 0L);
    }

    private static final class FailingDeleteAccessor implements org.pangrova.connector.api.index.FileSystemAccessor {
        @Override public java.io.InputStream openInputStream(String path) {
            throw new UnsupportedOperationException();
        }
        @Override public java.io.OutputStream openOutputStream(String path) {
            throw new UnsupportedOperationException();
        }
        @Override public void deleteFile(String path) throws java.io.IOException {
            throw new java.io.IOException("storage unavailable");
        }
        @Override public boolean exists(String path) { return true; }
        @Override public long fileSize(String path) { throw new UnsupportedOperationException(); }
        @Override public List<String> listFiles(String directoryPath) { return List.of(); }
        @Override public void close() {}
    }

    /**
     * In-memory IndexMetadataStore that tracks generation-based GC behavior.
     * Stale mappings are returned directly; removal is tracked for assertions.
     */
    static final class GenerationTrackingStore implements IndexMetadataStore {
        int mappingReadCalls;
        private final Map<String, IndexDescriptor> descriptors = new HashMap<>();
        private final List<IndexFileMapping> staleMappings = new ArrayList<>();
        private final Map<Long, IndexFileMapping> mappingIds = new LinkedHashMap<>();
        private long nextMappingId;
        private long mappingLastId;
        private long mappingUpperId;
        private long mappingRevision;
        private final Map<UUID, MappedArtifactRetirement> pendingRetirements = new LinkedHashMap<>();
        final CopyOnWriteArrayList<String> removedMappings = new CopyOnWriteArrayList<>();
        boolean rejectMappingRemoval;
        boolean nativeRetirementPending;
        private long sweepRevision;
        private String sweepLastIndexId;
        private String sweepUpperIndexId;
        final CopyOnWriteArrayList<String> purgedIndexes = new CopyOnWriteArrayList<>();

        void addDescriptor(IndexDescriptor d) { descriptors.put(d.indexId(), d); }
        void addStaleMapping(IndexFileMapping m) {
            staleMappings.add(m);
            mappingIds.put(++nextMappingId, m);
        }

        @Override public void withIndexLifecycleLock(String indexId, Runnable action) {
            action.run();
        }

        @Override public void registerIndex(IndexDescriptor d) {}
        @Override public void updateIndexState(String id, String s, Instant t) {}
        @Override public boolean beginIndexGeneration(String id, int next, String snapshot,
                Instant timestamp, Instant expected, IndexState state, int generation) { return false; }
        @Override public org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest publishIndexGeneration(
                org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest request) { throw new AssertionError(); }
        @Override public Optional<org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest>
                findActiveIndexGeneration(String id) { return Optional.empty(); }
        @Override public Optional<IndexDescriptor> findIndex(String id) {
            return Optional.ofNullable(descriptors.get(id));
        }
        @Override public List<IndexDescriptor> findIndexesByTable(String tenantId, String c, String s, String t) { return List.of(); }
        @Override public void dropIndex(String id, Instant t) {}
        @Override public DroppedMappingRetirement retireDroppedIndexMappingPage(String id,
                Instant expectedUpdatedAt, int expectedGeneration, int limit) {
            var descriptor = descriptors.get(id);
            if (descriptor == null || !descriptor.updatedAt().equals(expectedUpdatedAt)
                    || descriptor.state() != IndexState.DROPPED || descriptor.generation() != expectedGeneration) {
                return new DroppedMappingRetirement(MappingRetirementState.FENCE_CHANGED, 0);
            }
            var mappings = staleMappings.stream().filter(item -> item.indexId().equals(id))
                    .sorted(java.util.Comparator.comparingInt(IndexFileMapping::generation)
                            .thenComparing(IndexFileMapping::dataFilePath)).limit(limit).toList();
            int removed = removeOrphanMappings(id, IndexState.DROPPED, expectedGeneration, mappings).mappingsRemoved();
            if (removed != mappings.size()) throw new IllegalStateException("Incomplete page retirement");
            boolean remains = staleMappings.stream().anyMatch(item -> item.indexId().equals(id));
            return new DroppedMappingRetirement(remains ? MappingRetirementState.MORE_MAPPINGS
                    : MappingRetirementState.DRAINED, removed);
        }
        @Override public void purgeIndex(String id) {
            purgedIndexes.add(id);
            descriptors.remove(id);
        }
        @Override public void batchRegisterIndexFiles(String owner, List<IndexFileMapping> m) {}
        @Override public Set<String> getIndexedDataFilePaths(String id, int generation) {
            return staleMappings.stream()
                    .filter(mapping -> id.equals(mapping.indexId()) && mapping.generation() == generation)
                    .map(IndexFileMapping::dataFilePath).collect(java.util.stream.Collectors.toUnmodifiableSet());
        }
        @Override public List<IndexFileMapping> getIndexFileMappings(String id) {
            mappingReadCalls++;
            return staleMappings.stream().filter(mapping -> id.equals(mapping.indexId())).toList();
        }

        @Override public void removeIndexFileMapping(String id, String path) {
            removedMappings.add(id + ":" + path);
        }
        @Override
        public OrphanRemoval removeOrphanMappings(String indexId, IndexState expectedState,
                                                  int expectedGeneration, List<IndexFileMapping> mappings) {
            IndexDescriptor desc = descriptors.get(indexId);
            if (rejectMappingRemoval || desc == null
                    || desc.state() != expectedState || desc.generation() != expectedGeneration) {
                return new OrphanRemoval(0, java.util.Set.of());
            }
            int removed = 0;
            var removedRows = new LinkedHashMap<String, IndexFileMapping>();
            for (var mapping : mappings) {
                if (staleMappings.remove(mapping)) {
                    removedMappings.add(mapping.indexId() + ":" + mapping.dataFilePath());
                    mappingIds.values().remove(mapping);
                    removedRows.put(mapping.indexFilePath(), mapping);
                    removed++;
                }
            }
            staleMappings.stream().map(IndexFileMapping::indexFilePath).forEach(removedRows::remove);
            for (var mapping : removedRows.values()) {
                UUID id = UUID.randomUUID();
                pendingRetirements.put(id, new MappedArtifactRetirement(id, indexId, desc.tenantId(),
                        desc.catalogName(), desc.schemaName(), desc.tableName(), mapping.dataFilePath(),
                        mapping.indexFilePath(), mapping.generation()));
            }
            return new OrphanRemoval(removed, removedRows.keySet());
        }
        @Override public List<MappedArtifactRetirement> pollMappedArtifactRetirements(int limit) {
            return pendingRetirements.values().stream().limit(limit).toList();
        }
        @Override public boolean beginMappedArtifactReclaim(MappedArtifactRetirement retirement) {
            return retirement.equals(pendingRetirements.get(retirement.retirementId()));
        }
        @Override public void completeMappedArtifactReclaim(MappedArtifactRetirement retirement) {
            pendingRetirements.remove(retirement.retirementId());
        }
        @Override public boolean hasPendingNativeGenerationRetirement(String indexId) {
            return nativeRetirementPending;
        }
        @Override public boolean hasPendingMappedArtifactRetirements(String indexId) {
            return pendingRetirements.values().stream().anyMatch(item -> item.indexId().equals(indexId));
        }

        @Override public void markOrphanedByDataFiles(String id, List<String> paths) {}
        @Override public StaleMappingPage loadStaleMappingPage(long ms, Instant createdBefore, int limit) {
            long upper = mappingUpperId == 0 ? nextMappingId : mappingUpperId;
            var visited = mappingIds.entrySet().stream()
                    .filter(row -> row.getKey() > mappingLastId && row.getKey() <= upper).limit(limit).toList();
            long last = visited.isEmpty() ? mappingLastId : visited.get(visited.size() - 1).getKey();
            var candidates = visited.stream().map(Map.Entry::getValue)
                    .filter(mapping -> mapping.lastVerifiedAt() < ms && mapping.createdAt().isBefore(createdBefore))
                    .toList();
            return new StaleMappingPage(mappingRevision, upper, last, visited.size(), candidates,
                    visited.size() < limit || last == upper);
        }
        @Override public boolean completeStaleMappingPage(StaleMappingPage page) {
            if (page.revision() != mappingRevision) return false;
            mappingRevision++;
            mappingLastId = page.exhausted() ? 0 : page.lastVisitedId();
            mappingUpperId = page.exhausted() ? 0 : page.upperMappingId();
            return true;
        }
        @Override public void updateLastVerifiedAt(String id, String path, long ts) {}
        @Override public List<IndexDescriptor> findIndexesByColumn(
                String tenantId, String c, String s, String t, String col) { return List.of(); }
        @Override public void renameColumnInIndexes(
                String tenantId, String c, String s, String t, String old, String n) {}
        @Override public void dropAllIndexesForTable(String tenantId, String c, String s, String t, Instant ts) {}
        @Override public void renameTable(String tenantId, String c, String s, String old, String n) {}
        @Override public List<IndexDescriptor> findIndexesByState(IndexState state) {
            return descriptors.values().stream().filter(d -> d.state() == state).toList();
        }
        @Override
        public MaintenancePage loadMaintenancePage(IndexState state, Instant cutoff, int limit) {
            String upper = sweepUpperIndexId == null
                    ? findIndexesByState(state).stream().map(IndexDescriptor::indexId)
                            .max(String::compareTo).orElse(null)
                    : sweepUpperIndexId;
            List<IndexDescriptor> candidates = findIndexesByState(state).stream()
                    .filter(d -> d.updatedAt().isBefore(cutoff))
                    .filter(d -> upper != null && d.indexId().compareTo(upper) <= 0)
                    .filter(d -> sweepLastIndexId == null || d.indexId().compareTo(sweepLastIndexId) > 0)
                    .sorted(java.util.Comparator.comparing(IndexDescriptor::indexId)).limit(limit).toList();
            return new MaintenancePage(state, sweepRevision, upper, candidates, candidates.size() < limit);
        }
        @Override public boolean completeMaintenancePage(MaintenancePage page) {
            if (page.revision() != sweepRevision) return false;
            sweepRevision++;
            sweepUpperIndexId = page.exhausted() ? null : page.upperIndexId();
            sweepLastIndexId = page.exhausted() ? null : page.candidates().get(page.candidates().size() - 1).indexId();
            return true;
        }
        @Override public void updateLastIndexedSnapshotId(String id, String snap) {}
        @Override public Map<String, IndexDescriptor> findIndexesByIds(List<String> indexIds) {
            Map<String, IndexDescriptor> result = new HashMap<>();
            for (String id : indexIds) {
                IndexDescriptor d = descriptors.get(id);
                if (d != null) result.put(id, d);
            }
            return result;
        }
    }

    /** Minimal CatalogDeploymentRepository for CatalogRegistry initialization. */
    static final class StubCatalogDeployments implements CatalogDeploymentRepository {
        @Override
        public java.util.Optional<org.pangrova.metadata.api.catalog.CatalogDescriptor>
                findCatalogDescriptorRevision(String name, String incarnationId, long revision) {
            throw new UnsupportedOperationException("This fixture does not store deployment history");
        }

        @Override public void saveCatalogDescriptor(CatalogDescriptor d) {}
        @Override public Optional<CatalogDescriptor> getCatalogDescriptor(String n) { return Optional.empty(); }
        @Override public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) { throw new UnsupportedOperationException("Read-only catalog fixture"); }
        @Override public List<CatalogDescriptor> listAllCatalogDescriptors() { return List.of(); }

    }
}
