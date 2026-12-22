package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.pangrova.persistence.catalog.api.exception.LanceSnapshotConflictException;
import org.pangrova.persistence.catalog.api.source.LanceSnapshotRegistry;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcLanceSnapshotRegistryTest {

    private static JdbcLanceSnapshotRegistry registry;

    @BeforeAll
    static void openRegistry() throws Exception {
        registry = new JdbcLanceSnapshotRegistry(MigratedPostgres.create());
    }

    @Test
    void registerAndListSnapshot() {
        var snapshot = LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/dataset", 1L, "_pangrova/prepared/abc.manifest",
                "aabbccdd".repeat(8), "ccddffee".repeat(8));
        registry.register(snapshot);

        var results = registry.listByDataset("s3://bucket/dataset");
        assertThat(results).hasSize(1);
        assertThat(results.get(0).datasetUri()).isEqualTo("s3://bucket/dataset");
        assertThat(results.get(0).version()).isEqualTo(1L);
        assertThat(results.get(0).manifestPath()).isEqualTo("_pangrova/prepared/abc.manifest");
        assertThat(results.get(0).manifestSha256()).isEqualTo("aabbccdd".repeat(8));
        assertThat(results.get(0).schemaSha256()).isEqualTo("ccddffee".repeat(8));
        assertThat(results.get(0).registeredAtMs()).isGreaterThan(0);
    }

    @Test
    void listByDatasetReturnsEmptyForUnknown() {
        var results = registry.listByDataset("s3://unknown");
        assertThat(results).isEmpty();
    }

    @Test
    void registerMultipleVersionsOrderedByVersion() {
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/ordered", 5L, "path5", "aa55".repeat(16), "bb66".repeat(16)));
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/ordered", 2L, "path2", "cc77".repeat(16), "dd88".repeat(16)));
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/ordered", 10L, "path10", "ee99".repeat(16), "ff00".repeat(16)));

        var results = registry.listByDataset("s3://bucket/ordered");
        assertThat(results).hasSize(3);
        assertThat(results.get(0).version()).isEqualTo(2L);
        assertThat(results.get(1).version()).isEqualTo(5L);
        assertThat(results.get(2).version()).isEqualTo(10L);
    }

    @Test
    void duplicateRegistrationReplaysTheOriginalReceipt() {
        var snapshot = LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/replay", 1L, "path", "aabb".repeat(16), "ccdd".repeat(16));
        var original = registry.register(snapshot);
        var replay = registry.register(snapshot);

        assertThat(replay).isEqualTo(original);
        assertThat(registry.listByDataset("s3://bucket/replay")).hasSize(1);
    }

    @Test
    void conflictingContentForTheSameVersionIsRejected() {
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/conflict", 1L, "path-a", "aabb".repeat(16), "ccdd".repeat(16)));
        var conflicting = LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/conflict", 1L, "path-b", "eeff".repeat(16), "0011".repeat(16));

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> registry.register(conflicting))
                .isInstanceOf(LanceSnapshotConflictException.class);
        assertThat(registry.listByDataset("s3://bucket/conflict").get(0).manifestPath()).isEqualTo("path-a");
    }

    @Test
    void findSingleSnapshotByVersion() {
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/lookup", 1L, "path1", "aa".repeat(32), "bb".repeat(32)));
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/lookup", 2L, "path2", "cc".repeat(32), "dd".repeat(32)));

        var found = registry.find("s3://bucket/lookup", 2L);
        assertThat(found).isPresent();
        assertThat(found.get().version()).isEqualTo(2L);
        assertThat(found.get().manifestPath()).isEqualTo("path2");

        assertThat(registry.find("s3://bucket/lookup", 99L)).isEmpty();
    }

    @Test
    void differentDatasetsAreIsolated() {
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/a", 1L, "pathA", "aa".repeat(32), "bb".repeat(32)));
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/b", 1L, "pathB", "cc".repeat(32), "dd".repeat(32)));

        assertThat(registry.listByDataset("s3://bucket/a")).hasSize(1);
        assertThat(registry.listByDataset("s3://bucket/b")).hasSize(1);
        assertThat(registry.listByDataset("s3://bucket/a").get(0).manifestPath()).isEqualTo("pathA");
        assertThat(registry.listByDataset("s3://bucket/b").get(0).manifestPath()).isEqualTo("pathB");
    }
}
