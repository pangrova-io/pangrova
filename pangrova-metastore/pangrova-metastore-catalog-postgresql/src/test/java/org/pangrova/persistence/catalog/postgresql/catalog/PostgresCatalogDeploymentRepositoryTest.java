package org.pangrova.persistence.catalog.postgresql.catalog;

import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogArtifactProfileReference;
import org.pangrova.connector.api.enums.RoutePolicy;
import org.pangrova.connector.api.enums.WarehouseRoute;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * PostgreSQL integration test for {@link PostgresCatalogDeploymentRepository}.
 * Validates: R17.2, AC17
 */
class PostgresCatalogDeploymentRepositoryTest {

    private static PostgresCatalogDeploymentRepository store;
    private static DataSource dataSource;

    @BeforeAll
    static void initSchema() throws SQLException {
        dataSource = MigratedPostgres.create();
        store = new PostgresCatalogDeploymentRepository(dataSource);
    }

    @Test
    void startupSeedConcurrentReplayDriftAlterDropAndRecreate() throws Exception {
        var first = seed("startup_ha", "initial");
        var peer = seed(first.name(), "initial");
        var gate = new java.util.concurrent.CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var a = pool.submit(() -> {
                gate.await();
                return store.seedCatalog(first);
            });
            var b = pool.submit(() -> {
                gate.await();
                return store.seedCatalog(peer);
            });
            gate.countDown();
            assertThat(List.of(a.get(10, TimeUnit.SECONDS), b.get(10, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(true, false);
        } finally {
            pool.shutdownNow();
        }
        var original = store.findStartupSeed(first.name()).orElseThrow();
        assertThat(original.sameDefinition(first)).isTrue();
        assertThat(store.getCatalogDescriptor(first.name())).contains(original);
        var altered = new CatalogDescriptor(first.name(), first.type(), first.provider(), first.state(),
                Map.of("warehouse", "changed"), "", first.allowedTenants(), original.incarnationId(), 2);
        store.saveCatalogDescriptor(altered);
        assertThat(store.seedCatalog(peer)).isFalse();
        assertThat(store.getCatalogDescriptor(first.name())).contains(altered);
        assertThatThrownBy(() -> store.seedCatalog(seed(first.name(), "drift"))).hasMessageContaining("differs");
        assertThat(store.deleteCatalogDescriptor(altered.identity())).isTrue();
        assertThat(store.seedCatalog(first)).isFalse();
        assertThat(store.getCatalogDescriptor(first.name())).isEmpty();
        var replacement = seed(first.name(), "sql");
        store.saveCatalogDescriptor(replacement);
        assertThat(store.seedCatalog(first)).isFalse();
        assertThat(store.getCatalogDescriptor(first.name())).contains(replacement);
        try (var conn = dataSource.getConnection(); var ps = conn.prepareStatement(
                "DELETE FROM catalog_descriptor_revisions WHERE name=? AND incarnation_id=? AND revision=1")) {
            ps.setString(1, original.name());
            ps.setString(2, original.incarnationId());
            assertThatThrownBy(ps::executeUpdate).isInstanceOf(SQLException.class);
        }
    }

    @Test
    void startupSeedNeverAdoptsPreviouslyRegisteredSqlNames() {
        var original = seed("startup_sql_owner", "sql");
        var proposed = seed(original.name(), "startup");
        store.saveCatalogDescriptor(original);
        assertThatThrownBy(() -> store.seedCatalog(proposed)).hasMessageContaining("belongs to SQL");
        assertThat(store.findStartupSeed(original.name())).isEmpty();
        assertThat(store.deleteCatalogDescriptor(original.identity())).isTrue();
        assertThatThrownBy(() -> store.seedCatalog(proposed)).hasMessageContaining("belongs to SQL");
        assertThat(store.findStartupSeed(original.name())).isEmpty();
        assertThat(store.getCatalogDescriptor(original.name())).isEmpty();
    }

    @Test
    void declaredArtifactProfileIsBoundToExactCatalogRevision() {
        verifyArtifactProfileHistory(store);
    }

    static void verifyArtifactProfileHistory(PostgresCatalogDeploymentRepository repository) {
        var original = seed("artifact_profile_history", "s3://artifacts/warehouse");
        repository.saveCatalogDescriptor(original);
        var id = java.util.UUID.fromString("88b9c9e9-2231-490a-a300-c39027a728c7");
        var props = new java.util.HashMap<>(original.properties());
        props.put(CatalogArtifactProfileReference.NAME, "media_profile");
        props.put(CatalogArtifactProfileReference.INCARNATION, id.toString());
        props.put(CatalogArtifactProfileReference.REVISION, "7");
        var successor = new CatalogDescriptor(original.name(), original.type(), original.provider(), original.state(),
                props, original.comment(), original.allowedTenants(), original.incarnationId(), 2);
        repository.saveCatalogDescriptor(successor);
        var exact = repository.findCatalogDescriptorRevision(original.name(), original.incarnationId(), 2)
                .orElseThrow().artifactProfileReference();
        assertThat(exact).contains(new CatalogArtifactProfileReference("media_profile", id, 7));
        assertThat(repository.findCatalogDescriptorRevision(original.name(), original.incarnationId(), 1)
                .orElseThrow().artifactProfileReference()).isEmpty();
        assertThat(repository.getCatalogDescriptor(original.name()).orElseThrow().artifactProfileReference())
                .isEqualTo(exact);
    }

    @Test
    void sealedSuccessorAndStartupSeedPreserveExactHistoricalIdentity() {
        verifySealedRevisions(store);
    }

    static void verifySealedRevisions(PostgresCatalogDeploymentRepository repository) {
        var original = seed("sealed_successor", "warehouse");
        repository.saveCatalogDescriptor(original);
        var contract = new ConnectorStorageContract(original.provider(), 1, Map.of(
                WarehouseRoute.S3,
                RoutePolicy.REQUIRE_STANDARD_BINDING,
                WarehouseRoute.OSS, RoutePolicy.VALIDATE_ONLY,
                WarehouseRoute.OTHER, RoutePolicy.VALIDATE_ONLY));
        var successor = new CatalogDescriptor(original.name(), original.type(), original.provider(), original.state(),
                original.properties(), original.comment(), original.allowedTenants(), original.incarnationId(), 2)
                .withStorageContract(contract);
        repository.saveCatalogDescriptor(successor);
        assertThat(repository.getCatalogDescriptor(original.name())).contains(successor);
        assertThat(repository.findCatalogDescriptorRevision(original.name(), original.incarnationId(), 1))
                .contains(original);
        assertThat(repository.findCatalogDescriptorRevision(original.name(), original.incarnationId(), 2))
                .contains(successor);

        var startup = seed("sealed_startup", "warehouse").withStorageContract(contract);
        assertThat(repository.seedCatalog(startup)).isTrue();
        assertThat(repository.findStartupSeed(startup.name())).contains(startup);
        assertThat(repository.getCatalogDescriptor(startup.name())).contains(startup);
        assertThat(repository.seedCatalog(startup)).isFalse();
    }

    private static CatalogDescriptor seed(String name, String location) {
        return new CatalogDescriptor(name, CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("warehouse", location), "", Set.of("tenant"));
    }

    @Test
    void getCatalogDescriptorReturnsInsertedRow() throws SQLException {
        insertCatalog("test_catalog", CatalogType.INTERNAL, "iceberg",
                CatalogState.ACTIVE, "{}", "test comment", "[]");

        Optional<CatalogDescriptor> result = store.getCatalogDescriptor("test_catalog");

        assertThat(result).isPresent();
        CatalogDescriptor d = result.get();
        assertThat(d.name()).isEqualTo("test_catalog");
        assertThat(d.type()).isEqualTo(CatalogType.INTERNAL);
        assertThat(d.provider()).isEqualTo("iceberg");
        assertThat(d.state()).isEqualTo(CatalogState.ACTIVE);
        assertThat(d.comment()).isEqualTo("test comment");
    }

    @Test
    void listAllCatalogDescriptorsReturnsAll() throws SQLException {
        insertCatalog("list_a", CatalogType.CONNECTOR, "hive",
                CatalogState.ACTIVE, "{}", "", "[]");
        insertCatalog("list_b", CatalogType.FEDERATION, "trino",
                CatalogState.CREATING, "{}", "", "[]");

        List<CatalogDescriptor> all = store.listAllCatalogDescriptors();

        assertThat(all.stream().map(CatalogDescriptor::name))
                .contains("list_a", "list_b");
    }

    @Test
    void deleteCatalogDescriptorRemovesIt() throws SQLException {
        insertCatalog("to_delete", CatalogType.INTERNAL, "iceberg",
                CatalogState.ACTIVE, "{}", "", "[]");

        store.deleteCatalogDescriptor(store.getCatalogDescriptor("to_delete").orElseThrow().identity());

        assertThat(store.getCatalogDescriptor("to_delete")).isEmpty();
    }

    @Test
    void conditionalDropRejectsBothOldRevisionAndOldIncarnation() {
        var first = new CatalogDescriptor("drop_fence", CatalogType.INTERNAL, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of());
        var second = new CatalogDescriptor(first.name(), first.type(), first.provider(), first.state(),
                first.properties(), first.comment(), first.allowedTenants(), first.incarnationId(), 2);
        store.saveCatalogDescriptor(first);
        store.saveCatalogDescriptor(second);
        assertThat(store.deleteCatalogDescriptor(first.identity())).isFalse();
        assertThat(store.getCatalogDescriptor(first.name())).contains(second);
        assertThat(store.findCurrentDeployment(first.name())).contains(second.identity());
        assertThat(store.deleteCatalogDescriptor(second.identity())).isTrue();
        var staleUpdate = new CatalogDescriptor(first.name(), first.type(), first.provider(), first.state(),
                first.properties(), first.comment(), first.allowedTenants(), first.incarnationId(), 3);
        assertThatThrownBy(() -> store.saveCatalogDescriptor(staleUpdate)).hasMessageContaining("revision fence");
        assertThat(store.getCatalogDescriptor(first.name())).isEmpty();
        assertThat(store.findCurrentDeployment(first.name())).isEmpty();
        assertThat(store.findCatalogDescriptorRevision(first.name(), first.incarnationId(), 3)).isEmpty();

        var replacement = new CatalogDescriptor(first.name(), first.type(), first.provider(),
                first.state(), Map.of(), "", Set.of());
        store.saveCatalogDescriptor(replacement);
        assertThat(store.deleteCatalogDescriptor(first.identity())).isFalse();
        assertThat(store.getCatalogDescriptor(first.name())).contains(replacement);
        assertThat(store.findCurrentDeployment(first.name())).contains(replacement.identity());
    }

    @Test
    void saveCatalogDescriptorUpsertsExisting() {
        CatalogDescriptor original = new CatalogDescriptor(
                "upsert_test", CatalogType.INTERNAL, "iceberg",
                CatalogState.CREATING, Map.of(), "original", Set.of());
        store.saveCatalogDescriptor(original);

        CatalogDescriptor updated = new CatalogDescriptor(
                "upsert_test", CatalogType.INTERNAL, "iceberg",
                CatalogState.ACTIVE, Map.of("key", "val"), "updated", Set.of(),
                original.incarnationId(), original.revision() + 1);
        store.saveCatalogDescriptor(updated);

        Optional<CatalogDescriptor> result = store.getCatalogDescriptor("upsert_test");
        assertThat(result).isPresent();
        assertThat(result.get().state()).isEqualTo(CatalogState.ACTIVE);
        assertThat(result.get().comment()).isEqualTo("updated");
        assertThat(result.get().incarnationId()).isEqualTo(original.incarnationId());
        assertThat(result.get().revision()).isEqualTo(2);
        assertThat(store.findCatalogDescriptorRevision(
                original.name(), original.incarnationId(), 1)).contains(original);
        assertThat(store.findCatalogDescriptorRevision(
                updated.name(), updated.incarnationId(), 2)).contains(updated);
        assertThat(store.findCatalogDescriptorRevision(
                updated.name(), updated.incarnationId(), 3)).isEmpty();
        assertThat(store.findCatalogDescriptorRevision(
                updated.name(), "another-incarnation", 1)).isEmpty();
    }

    @Test
    void historicalRevisionSurvivesDropAndNewIncarnation() {
        CatalogDescriptor old = new CatalogDescriptor(
                "recreated_catalog", CatalogType.INTERNAL, "iceberg",
                CatalogState.ACTIVE, Map.of("endpoint", "old"), "", Set.of("tenant-a"));
        store.saveCatalogDescriptor(old);
        store.deleteCatalogDescriptor(old.identity());

        CatalogDescriptor replacement = new CatalogDescriptor(
                old.name(), CatalogType.INTERNAL, "iceberg",
                CatalogState.ACTIVE, Map.of("endpoint", "new"), "", Set.of("tenant-b"));
        store.saveCatalogDescriptor(replacement);

        assertThat(store.findCatalogDescriptorRevision(
                old.name(), old.incarnationId(), old.revision())).contains(old);
        assertThat(store.findCatalogDescriptorRevision(
                replacement.name(), replacement.incarnationId(), replacement.revision()))
                .contains(replacement);
        assertThat(store.findCatalogDescriptorRevision(old.name(), "", 1)).isEmpty();
        assertThat(store.findCatalogDescriptorRevision(old.name(), old.incarnationId(), 0)).isEmpty();
    }

    @Test
    void rejectedRevisionDoesNotAlterCurrentOrHistoricalSnapshot() throws SQLException {
        CatalogDescriptor first = new CatalogDescriptor(
                "fenced_history", CatalogType.INTERNAL, "iceberg",
                CatalogState.ACTIVE, Map.of("endpoint", "one"), "", Set.of());
        store.saveCatalogDescriptor(first);
        CatalogDescriptor conflicting = new CatalogDescriptor(
                first.name(), first.type(), first.provider(), first.state(),
                Map.of("endpoint", "forged"), "", Set.of(), first.incarnationId(), 1);

        assertThatThrownBy(() -> store.saveCatalogDescriptor(conflicting))
                .isInstanceOf(org.pangrova.persistence.catalog.api.exception.MetastoreException.class)
                .hasMessageContaining("revision fence");
        assertThat(store.getCatalogDescriptor(first.name())).contains(first);
        assertThat(store.findCatalogDescriptorRevision(
                first.name(), first.incarnationId(), 1)).contains(first);

        try (Connection conn = dataSource.getConnection();
                var ps = conn.prepareStatement("UPDATE catalog_descriptor_revisions "
                        + "SET provider='forged' WHERE name=? AND incarnation_id=? AND revision=1")) {
            ps.setString(1, first.name());
            ps.setString(2, first.incarnationId());
            assertThatThrownBy(ps::executeUpdate)
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("immutable");
        }
    }

    @Test
    void currentAndHistoryBecomeVisibleTogetherAfterBlockedHistoryInsert() throws Exception {
        DataSource isolated = MigratedPostgres.create();
        var isolatedStore = new PostgresCatalogDeploymentRepository(isolated);
        CatalogDescriptor first = new CatalogDescriptor(
                "atomic_catalog", CatalogType.INTERNAL, "iceberg", CatalogState.ACTIVE,
                Map.of("version", "one"), "", Set.of());
        isolatedStore.saveCatalogDescriptor(first);
        CatalogDescriptor second = new CatalogDescriptor(
                first.name(), first.type(), first.provider(), first.state(),
                Map.of("version", "two"), "", Set.of(), first.incarnationId(), 2);

        var executor = Executors.newSingleThreadExecutor();
        try (Connection blocker = isolated.getConnection()) {
            blocker.setAutoCommit(false);
            try (var lock = blocker.createStatement()) {
                lock.execute("LOCK TABLE catalog_descriptor_revisions IN SHARE MODE");
            }
            var writer = executor.submit(() -> isolatedStore.saveCatalogDescriptor(second));
            try {
                assertThat(waitForHistoryInsertLock(isolated)).isTrue();
                assertThat(isolatedStore.getCatalogDescriptor(first.name())).contains(first);
                assertThat(isolatedStore.findCatalogDescriptorRevision(
                        first.name(), first.incarnationId(), 1)).contains(first);
                assertThat(isolatedStore.findCatalogDescriptorRevision(
                        first.name(), first.incarnationId(), 2)).isEmpty();
            } finally {
                blocker.commit();
            }
            writer.get(10, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }

        assertThat(isolatedStore.getCatalogDescriptor(first.name())).contains(second);
        assertThat(isolatedStore.findCatalogDescriptorRevision(
                first.name(), first.incarnationId(), 2)).contains(second);
    }

    private static boolean waitForHistoryInsertLock(DataSource source) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try (Connection reader = source.getConnection();
                var ps = reader.prepareStatement("SELECT count(*) FROM pg_locks "
                        + "WHERE relation='catalog_descriptor_revisions'::regclass AND NOT granted")) {
            while (System.nanoTime() < deadline) {
                try (var rows = ps.executeQuery()) {
                    rows.next();
                    if (rows.getLong(1) > 0) {
                        return true;
                    }
                }
                Thread.yield();
            }
        }
        return false;
    }

    // --- Helpers ---

    private static void insertCatalog(
            String name, CatalogType type, String provider,
            CatalogState state, String propertiesJson,
            String comment, String allowedTenantsJson) throws SQLException {
        String sql = "INSERT INTO catalog_definitions (name, type, provider, state, "
                + "properties, comment, allowed_tenants) VALUES (?, ?, ?, ?, ?, ?, ?) "
                + "ON CONFLICT (name) DO UPDATE SET type=EXCLUDED.type, "
                + "provider=EXCLUDED.provider, state=EXCLUDED.state, "
                + "properties=EXCLUDED.properties, comment=EXCLUDED.comment, "
                + "allowed_tenants=EXCLUDED.allowed_tenants";
        try (Connection conn = dataSource.getConnection();
             var ps = conn.prepareStatement(sql)) {
            ps.setString(1, name);
            ps.setString(2, type.name());
            ps.setString(3, provider);
            ps.setString(4, state.name());
            ps.setObject(5, propertiesJson, Types.OTHER);
            ps.setString(6, comment);
            ps.setObject(7, allowedTenantsJson, Types.OTHER);
            ps.executeUpdate();
        }
    }
}
