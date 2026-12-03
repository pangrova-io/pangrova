package org.pangrova.indexing.storage;

import org.pangrova.indexing.api.data.BloomFilterIndexData;
import org.pangrova.indexing.api.data.IndexData;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link IndexCache} dataFileIndex secondary index.
 * Validates O(k) invalidation by dataFilePath and cross-index cleanup
 * between indexIdIndex and dataFileIndex.
 */
class IndexCacheDataFileIndexTest {

    private static IndexData testData(int marker) {
        return new BloomFilterIndexData(new byte[]{(byte) marker}, 3, 8);
    }

    @Test
    void invalidateDataFileRemovesAllEntriesForPath() {
        IndexCache cache = new IndexCache(1024 * 1024);
        String targetFile = "/data/file-A.parquet";

        cache.put("idx-1", targetFile, 0, testData(1));
        cache.put("idx-2", targetFile, 0, testData(2));
        cache.put("idx-1", "/data/file-B.parquet", 0, testData(3));

        cache.invalidateDataFile(targetFile);

        assertThat(cache.get("idx-1", targetFile, 0)).isNull();
        assertThat(cache.get("idx-2", targetFile, 0)).isNull();
        assertThat(cache.get("idx-1", "/data/file-B.parquet", 0)).isNotNull();
    }

    @Test
    void invalidateDataFileCleansUpIndexIdIndex() {
        IndexCache cache = new IndexCache(1024 * 1024);
        String targetFile = "/data/file-A.parquet";

        cache.put("idx-1", targetFile, 0, testData(1));
        cache.put("idx-1", "/data/file-B.parquet", 0, testData(2));

        cache.invalidateDataFile(targetFile);

        // idx-1 still has file-B, so invalidateIndex should only remove file-B
        cache.invalidateIndex("idx-1");
        assertThat(cache.get("idx-1", "/data/file-B.parquet", 0)).isNull();
        assertThat(cache.size()).isEqualTo(0);
    }

    @Test
    void invalidateIndexCleansUpDataFileIndex() {
        IndexCache cache = new IndexCache(1024 * 1024);
        String file = "/data/file-A.parquet";

        cache.put("idx-1", file, 0, testData(1));
        cache.put("idx-2", file, 0, testData(2));

        cache.invalidateIndex("idx-1");

        // idx-2 entry for the same file should still exist
        assertThat(cache.get("idx-2", file, 0)).isNotNull();
        assertThat(cache.get("idx-1", file, 0)).isNull();

        // invalidateDataFile should now only remove idx-2's entry
        cache.invalidateDataFile(file);
        assertThat(cache.size()).isEqualTo(0);
    }

    @Test
    void invalidateDataFileForNonExistentPathIsNoOp() {
        IndexCache cache = new IndexCache(1024 * 1024);
        cache.put("idx-1", "/data/file-A.parquet", 0, testData(1));

        cache.invalidateDataFile("/data/non-existent.parquet");

        assertThat(cache.size()).isEqualTo(1);
        assertThat(cache.get("idx-1", "/data/file-A.parquet", 0)).isNotNull();
    }

    @Test
    void invalidateDataFileHandlesMultipleGenerations() {
        IndexCache cache = new IndexCache(1024 * 1024);
        String file = "/data/file-A.parquet";

        cache.put("idx-1", file, 0, testData(1));
        cache.put("idx-1", file, 1, testData(2));

        cache.invalidateDataFile(file);

        assertThat(cache.get("idx-1", file, 0)).isNull();
        assertThat(cache.get("idx-1", file, 1)).isNull();
        assertThat(cache.size()).isEqualTo(0);
    }

    @Test
    void olderGenerationCleanupMaintainsDataFileIndex() {
        IndexCache cache = new IndexCache(1024 * 1024);
        String file = "/data/file-A.parquet";

        cache.put("idx-1", file, 0, testData(1));

        // Cache miss with newer generation triggers older generation cleanup
        IndexData result = cache.get("idx-1", file, 2);
        assertThat(result).isNull();

        // Old generation entry should be gone
        assertThat(cache.get("idx-1", file, 0)).isNull();

        // dataFileIndex should be cleaned up too — invalidateDataFile should be no-op
        cache.invalidateDataFile(file);
        assertThat(cache.size()).isEqualTo(0);
    }

    @Test
    void zeroPayloadAndEvictedOrInvalidatedScopesAreBoundedByResidentEntries() {
        var cache = new IndexCache(8192);
        var empty = new org.pangrova.indexing.api.data.BTreeIndexData(java.util.List.of());
        for (int i = 0; i < 20000; i++) {
            cache.put("idx-" + i, "file-" + i, 0, empty);
        }
        assertThat(cache.size()).isBetween(1, 80);
        assertThat(cache.retainedScopes()).isEqualTo(2 * cache.size());
        for (int i = 0; i < 20000; i++) {
            if (i % 2 == 0) cache.invalidateIndex("idx-" + i);
            else cache.invalidateDataFile("file-" + i);
        }
        assertThat(cache.size()).isZero();
        assertThat(cache.retainedScopes()).isZero();
    }

    @Test
    void concurrentMembershipChangesLeaveNoUnreachableReverseKeys() throws Exception {
        var cache = new IndexCache(8192);
        var data = new org.pangrova.indexing.api.data.BTreeIndexData(java.util.List.of());
        var pool = java.util.concurrent.Executors.newFixedThreadPool(4);
        try {
            var tasks = new java.util.ArrayList<java.util.concurrent.Future<?>>();
            for (int n = 0; n < 4; n++) {
                final int worker = n;
                tasks.add(pool.submit(() -> {
                    for (int i = 0; i < 2500; i++) {
                        var id = "index" + ((i + worker) % 9);
                        var file = "file" + ((i * 7 + worker) % 67);
                        cache.put(id, file, i % 3, data);
                        if (i % 5 == 0) cache.invalidateDataFile(file);
                        if (i % 11 == 0) cache.invalidateIndex(id);
                        cache.get(id, file, (i + 1) % 3);
                    }
                }));
            }
            for (var task : tasks) task.get(30, java.util.concurrent.TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }
        for (int i = 0; i < 9; i++) cache.invalidateIndex("index" + i);
        assertThat(cache.size()).isZero();
        assertThat(cache.retainedScopes()).isZero();
    }
}
