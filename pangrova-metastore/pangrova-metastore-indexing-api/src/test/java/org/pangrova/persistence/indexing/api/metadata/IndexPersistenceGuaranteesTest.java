package org.pangrova.persistence.indexing.api.metadata;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexPersistenceGuaranteesTest {
    @Test
    void absentDurableOperationsRejectWithoutReportingSuccessOrMissingState() {
        IndexMetadataStore store = emptyStore();
        assertThatThrownBy(() -> store.pollCacheEvents(0, 5)).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> store.insertCacheEvent("drop", "i", "c", "s", "t", Instant.EPOCH))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> store.deleteFileMappingsByGeneration("i", 2))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> store.isIndexGenerationBuildable("i", 2))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> store.isIndexSnapshotBuildable("i", "snapshot"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> store.failIndexGeneration("i", 2, Instant.EPOCH, Instant.EPOCH, "lost"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> store.findIndexBuildRecoveryCandidates())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> store.loadScalarBuildRecoveryPage(Instant.EPOCH, null, 100))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> store.abandonIndexGeneration(
                "i", 2, Instant.EPOCH, Instant.EPOCH, Instant.EPOCH, "lost"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> store.completeIndexBuildCleanup(
                "i", 2, Instant.EPOCH, Instant.EPOCH, org.pangrova.indexing.api.enums.IndexState.READY, 1))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> store.batchInsertFileStatistics("tenant", "c", "s", "t", List.of()))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> store.deleteFileStatistics("tenant", "c", "s", "t", List.of("data")))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> store.getFileStatistics("tenant", "c", "s", "t", "snapshot", List.of(), List.of()))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void boundedStaleMappingSelectionDoesNotSilentlyReturnAnEmptyResult() {
        var store = emptyStore();
        assertThatThrownBy(() -> store.loadStaleMappingPage(1000, Instant.EPOCH, 128))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> store.completeStaleMappingPage(
                new IndexCleanup.StaleMappingPage(0, 0, 0, 0, List.of(), true)))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void incompletePageCanContainNoCandidatesButMustVisitRows() {
        var page = new IndexCleanup.StaleMappingPage(0, 10, 5, 5, List.of(), false);
        assertThat(page.candidates()).isEmpty();
        assertThat(page.lastVisitedId()).isEqualTo(5);
        assertThatThrownBy(() -> new IndexCleanup.StaleMappingPage(0, 10, 0, 0, List.of(), false))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static IndexMetadataStore emptyStore() {
        return (IndexMetadataStore) Proxy.newProxyInstance(IndexMetadataStore.class.getClassLoader(),
                new Class<?>[]{IndexMetadataStore.class}, (proxy, method, args) ->
                        java.lang.reflect.InvocationHandler.invokeDefault(proxy, method, args));
    }
}
