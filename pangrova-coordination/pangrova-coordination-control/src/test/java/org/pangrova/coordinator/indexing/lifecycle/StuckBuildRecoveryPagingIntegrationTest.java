package org.pangrova.coordinator.indexing.lifecycle;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.build.IndexBuildContext;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.storage.IndexStorageManager;
import org.pangrova.indexing.strategy.IndexEngineRegistry;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual PostgreSQL generation and lease fences across bounded maintenance pages. */
class StuckBuildRecoveryPagingIntegrationTest {
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");
    private static final String TENANT = "paged-recovery";
    private static final String PRINCIPAL = "builder";
    private static final int FAILED_COUNT = 103;
    private static final Instant OLD = Instant.parse("2026-01-01T00:00:00Z");

    @TempDir
    Path directory;

    @Test
    void leaseChangeStopsOldScanAndNextLeaderRecoversEveryRemainingPage() throws Exception {
        var dataSource = SharedPostgresContainer.migratedDataSource("paged_recovery");
        GenerationAuthorityFixtures.provision(dataSource, TENANT, PRINCIPAL,
                DeferredAuthorizationScope.raw(TABLE, Set.of("value"), TABLE));
        var store = new JdbcIndexMetadataStore(dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        for (int i = 0; i < FAILED_COUNT; i++) {
            var descriptor = initial(String.format("failed-%03d", i));
            store.registerIndexWithBuildAuthority(descriptor, PRINCIPAL);
            assertThat(store.failIndexGeneration(descriptor.indexId(), 0, OLD,
                    OLD.plusSeconds(1), "source unavailable")).isTrue();
        }
        var live = initial("live");
        store.registerIndexWithBuildAuthority(live, PRINCIPAL);
        var claims = new JdbcIndexBuildClaimRepository(dataSource);
        assertThat(claims.tryClaim(live.indexId(), 0, "live-owner", Instant.now())).isTrue();

        var first = new MaintenanceLeaderElection(new JdbcDistributedLease(dataSource), "first");
        var next = new MaintenanceLeaderElection(new JdbcDistributedLease(dataSource), "next");
        var pageSizes = new ArrayList<Integer>();
        var failover = new AtomicBoolean(true);
        var observedStore = observe(store, first, next, pageSizes, failover);
        var config = new IndexingConfig(directory.toString(), false, null, null);
        var strategies = new IndexEngineRegistry(List.of());
        var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(strategies.providers()), true);
        try (var coordinator = new IndexBuildCoordinator(new IndexBuildContext(
                config, strategies, new IndexStorageManager(), serializer), null)) {
            var context = new IndexCommitContext(observedStore, new IndexBuildServices(coordinator, null),
                    new ConnectorAccessorResolver(null));
            // Failed legacy schema placeholders require explicit rebuild. Recovery
            // may retire the failed reservation but must never rebind their schema.
            var original = new StuckBuildRecovery(context, Duration.ofHours(1), 1, first);
            assertThat(original.recoverStuckBuilds()).isOne();
            assertThat(pageSizes).containsExactly(100);
            var replacement = new StuckBuildRecovery(context, Duration.ofHours(1), 1, next);
            assertThat(replacement.recoverStuckBuilds()).isEqualTo(FAILED_COUNT - 1);
            assertThat(pageSizes).containsExactly(100, 100, 2);
            assertThat(replacement.recoverStuckBuilds()).isZero();
            assertThat(store.findIndexBuildRecoveryCandidates())
                    .singleElement().satisfies(candidate -> {
                        assertThat(candidate.descriptor()).isEqualTo(live);
                        assertThat(candidate.state()).isEqualTo("BUILDING");
                    });
        } finally {
            first.release();
            next.release();
        }
    }

    private static IndexMetadataStore observe(
            IndexMetadataStore store, MaintenanceLeaderElection first, MaintenanceLeaderElection next,
            List<Integer> pageSizes, AtomicBoolean failover) {
        return (IndexMetadataStore) Proxy.newProxyInstance(IndexMetadataStore.class.getClassLoader(),
                new Class<?>[]{IndexMetadataStore.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("findIndexBuildRecoveryCandidates")) {
                        throw new AssertionError("Recovery must not load every build");
                    }
                    try {
                        Object result = method.invoke(store, arguments);
                        if (method.getName().equals("loadScalarBuildRecoveryPage")) {
                            var page = (IndexMetadataStore.IndexBuildRecoveryPage) result;
                            pageSizes.add(page.candidates().size());
                        }
                        if (method.getName().equals("completeIndexBuildCleanup")
                                && Boolean.TRUE.equals(result) && failover.compareAndSet(true, false)) {
                            assertThat(first.release()).isTrue();
                            assertThat(next.acquireOrRenewEpoch()).isPresent();
                        }
                        return result;
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
    }

    private static IndexDescriptor initial(String id) {
        return new IndexDescriptor(id, id, TABLE.catalog(), TABLE.schema(), TABLE.table(),
                List.of("value"), IndexType.BLOOM_FILTER, Map.of(), IndexState.BUILDING,
                null, 0, "snapshot-0", null, OLD, OLD, TENANT);
    }
}
