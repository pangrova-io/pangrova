package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.IndexSourceAuthority;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Shared real-PG assertions for independently readable Iceberg and Paimon scalar generations. */
final class ScalarCoverageRepairAssertions {
    private ScalarCoverageRepairAssertions() {}

    static void verifyRepair(JdbcIndexMetadataStore store, IndexBuildServices services,
            ConnectorAccessorResolver resolver, String indexId, String missingPath,
            Function<Boolean, IndexConsistencyChecker> checker, boolean verifyDisabled) throws Exception {
        var original = store.findIndex(indexId).orElseThrow();
        var published = store.findActiveIndexGeneration(indexId).orElseThrow();
        int generation = original.generation();
        var mappings = mappings(store, indexId, generation);
        assertThat(mappings).hasSizeGreaterThan(1).containsKey(missingPath);
        var pins = IndexSourceAuthority.forDescriptor(store, services, resolver, original).resolveSnapshotPinProvider();
        var retainedPins = pins.getSnapshotPinsForIndex(original.catalogName(), original.schemaName(),
                original.tableName(), indexId);
        assertThat(retainedPins).isNotEmpty();

        try (var disabled = checker.apply(false)) {
            disabled.checkAll();
            assertThat(store.findIndex(indexId)).contains(original);
            // A synthetic local metadata-loss fixture only: immutable data and
            // artifacts remain present, and no cleanup is run.
            store.removeIndexFileMapping(indexId, missingPath);
            assertThat(Files.exists(artifact(mappings.get(missingPath)))).isTrue();
            if (verifyDisabled) {
                disabled.checkAll();
                var stale = store.findIndex(indexId).orElseThrow();
                assertThat(stale.state()).isEqualTo(IndexState.STALE);
                assertThat(stale.staleReason()).isEqualTo(IndexConsistencyChecker.CURRENT_COVERAGE_MISMATCH);
                assertThat(stale.generation()).isEqualTo(generation);
                assertThat(store.findActiveIndexGeneration(indexId)).contains(published);
                disabled.checkAll();
                assertThat(store.findIndex(indexId)).contains(stale);
            }
            assertThat(pins.getSnapshotPinsForIndex(original.catalogName(), original.schemaName(),
                    original.tableName(), indexId)).containsAll(retainedPins);
        }

        try (var enabled = checker.apply(true)) {
            enabled.checkAll();
            var repaired = store.findIndex(indexId).orElseThrow();
            assertThat(repaired.state()).isEqualTo(IndexState.READY);
            assertThat(repaired.generation()).isEqualTo(generation + 1);
            assertThat(store.findActiveIndexGeneration(indexId)).hasValueSatisfying(active -> {
                assertThat(active.sourceSnapshot()).isEqualTo(published.sourceSnapshot());
                assertThat(active.sourceId()).isEqualTo(published.sourceId());
                assertThat(active.objectCount()).isEqualTo(mappings.size());
            });
            var replacement = mappings(store, indexId, repaired.generation());
            assertThat(replacement.keySet()).isEqualTo(mappings.keySet());
            for (var entry : replacement.entrySet()) {
                var previous = mappings.get(entry.getKey());
                assertThat(entry.getValue().indexFilePath()).isNotEqualTo(previous.indexFilePath());
                assertThat(Files.readAllBytes(artifact(entry.getValue())))
                        .containsExactly(Files.readAllBytes(artifact(previous)));
                assertThat(entry.getValue().checksum()).isEqualTo(previous.checksum());
            }
            assertThat(pins.getSnapshotPinsForIndex(original.catalogName(), original.schemaName(),
                    original.tableName(), indexId)).containsAll(retainedPins);
            enabled.checkAll();
            assertThat(store.findIndex(indexId)).contains(repaired);
        }
    }

    static void verifyConcurrentTransition(JdbcIndexMetadataStore store, String indexId, String missingPath,
            Function<IndexMetadataStore, IndexConsistencyChecker> checker) throws Exception {
        store.removeIndexFileMapping(indexId, missingPath);
        verifyConcurrentTransition(store, indexId, checker);
    }

    static void verifyConcurrentTransition(JdbcIndexMetadataStore store, String indexId,
            Function<IndexMetadataStore, IndexConsistencyChecker> checker) throws Exception {
        var base = store.findIndex(indexId).orElseThrow();
        var publication = store.findActiveIndexGeneration(indexId).orElseThrow();
        var observed = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var firstRead = new AtomicBoolean(true);
        var paused = (IndexMetadataStore) Proxy.newProxyInstance(
                IndexMetadataStore.class.getClassLoader(), new Class<?>[] {IndexMetadataStore.class},
                (proxy, method, args) -> {
                    Object result;
                    try {
                        result = method.invoke(store, args);
                    } catch (InvocationTargetException cause) {
                        throw cause.getCause();
                    }
                    if (method.getName().equals("inspectScalarGeneration")
                            && args[0] instanceof IndexGenerationManifest manifest
                            && indexId.equals(manifest.indexId()) && firstRead.compareAndSet(true, false)) {
                        observed.countDown();
                        if (!resume.await(30, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Timed out awaiting concurrent descriptor transition");
                        }
                    }
                    return result;
                });
        var executor = Executors.newSingleThreadExecutor();
        try (var consistency = checker.apply(paused)) {
            var check = executor.submit(consistency::checkAll);
            try {
                assertThat(observed.await(30, TimeUnit.SECONDS)).isTrue();
                assertThat(store.updateIndexState(indexId, IndexState.STALE.name(), Instant.now(),
                        "operator_rebuild_requested", base.updatedAt(), base.state().name(), base.generation()))
                        .isTrue();
                var competing = store.findIndex(indexId).orElseThrow();
                resume.countDown();
                check.get(30, TimeUnit.SECONDS);
                assertThat(store.findIndex(indexId)).contains(competing);
                assertThat(store.findActiveIndexGeneration(indexId)).contains(publication);
            } finally {
                resume.countDown();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    private static Map<String, IndexFileMapping> mappings(JdbcIndexMetadataStore store,
            String indexId, int generation) {
        return store.getIndexFileMappings(indexId).stream().filter(mapping -> mapping.generation() == generation)
                .collect(Collectors.toUnmodifiableMap(IndexFileMapping::dataFilePath, Function.identity()));
    }

    private static Path artifact(IndexFileMapping mapping) {
        return Path.of(URI.create(mapping.indexFilePath()));
    }
}
