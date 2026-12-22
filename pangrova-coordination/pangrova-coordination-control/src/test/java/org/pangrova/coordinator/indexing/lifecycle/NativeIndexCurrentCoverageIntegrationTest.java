package org.pangrova.coordinator.indexing.lifecycle;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DurableIndexBuildService;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.NativeIndexOutputFixture;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.config.ConsistencyConfig;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.config.LifecycleConfig;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.INDEX;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.TENANT;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.authority;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.buildCoordinator;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.descriptor;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.registry;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.snapshotMetadata;

/** Real PG lifecycle outcomes using the existing metadata-only connector fixture. */
class NativeIndexCurrentCoverageIntegrationTest extends ContainerTestBase {
    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void onlyQualifiedSelectedInventoryCanDriveCurrentCoverage(boolean inventoryAvailable) throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("native_current_inventory");
        var artifacts = GenerationAuthorityFixtures.artifacts();
        var builds = artifacts.builds(db);
        var indexes = new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
        indexes.registerIndex(descriptor(IndexState.BUILDING));
        GenerationAuthorityFixtures.provision(db, TENANT, "native-builder", authority());
        var publicationFixture = new NativeIndexCoverageLifecycleIntegrationTest();
        publicationFixture.temporaryDirectory = directory;
        publicationFixture.publishTwoPartitions(db, builds, artifacts.indexPublications(db), indexes);
        var ready = indexes.findIndex(INDEX).orElseThrow();
        var active = indexes.findActiveIndexGeneration(INDEX).orElseThrow();

        var catalog = registry(snapshotMetadata(), inventoryAvailable);
        var coordinator = buildCoordinator();
        var nativeBuilds = new DurableIndexBuildService(builds, indexes, catalog, NativeIndexOutputFixture.ROOT, session -> {
            throw new AssertionError("Current coverage must not acquire a new snapshot pin");
        }, NativeIndexOutputFixture::admit);
        var reads = new AtomicInteger();
        var config = new IndexingConfig(directory.toString(), false, null,
                new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, true, 2), null));
        var context = new IndexConsistencyContext(observeCoverageReads(indexes, reads),
                new IndexBuildServices(coordinator, nativeBuilds), new ConnectorAccessorResolver(catalog), config,
                new MaintenanceLeaderElection(new InMemoryDistributedLease(), "native-current-inventory"));
        try (var checker = new IndexConsistencyChecker(context, null)) {
            assertThat(nativeBuilds.publishedSourceProof(ready, active)).isPresent();
            checker.checkAll();
            assertThat(indexes.findIndex(INDEX)).contains(ready);
            assertThat(indexes.findActiveIndexGeneration(INDEX)).contains(active);
            assertThat(reads.get()).isEqualTo(inventoryAvailable ? 1 : 0);
        } finally {
            coordinator.close();
            catalog.shutdown();
        }
    }

    private static IndexMetadataStore observeCoverageReads(IndexMetadataStore store, AtomicInteger reads) {
        return (IndexMetadataStore) Proxy.newProxyInstance(IndexMetadataStore.class.getClassLoader(),
                new Class<?>[] {IndexMetadataStore.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("getNativeIndexSourcePaths")) reads.incrementAndGet();
                    try {
                        return method.invoke(store, arguments);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
    }
}
