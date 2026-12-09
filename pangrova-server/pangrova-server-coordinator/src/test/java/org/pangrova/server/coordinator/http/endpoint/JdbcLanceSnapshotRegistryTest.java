package org.pangrova.server.coordinator.http.endpoint;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.Statement;
import org.pangrova.server.coordinator.http.endpoint.exception.SnapshotConflictException;

class JdbcLanceSnapshotRegistryTest {

    private static PostgreSQLContainer<?> postgres;
    private static PGSimpleDataSource dataSource;
    private JdbcLanceSnapshotRegistry registry;

    @BeforeAll
    static void startPostgres() {
        postgres = new PostgreSQLContainer<>("postgres:16-alpine");
        postgres.start();
        dataSource = new PGSimpleDataSource();
        dataSource.setUrl(postgres.getJdbcUrl());
        dataSource.setUser(postgres.getUsername());
        dataSource.setPassword(postgres.getPassword());
    }

    @AfterAll
    static void stopPostgres() {
        if (postgres != null) {
            postgres.stop();
        }
    }

    @BeforeEach
    void createTable() throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement stmt = connection.createStatement()) {
            stmt.execute("DROP TABLE IF EXISTS lance_snapshot_registrations");
            stmt.execute("""
                    CREATE TABLE lance_snapshot_registrations (
                        dataset_uri TEXT NOT NULL,
                        version BIGINT NOT NULL,
                        manifest_path TEXT NOT NULL,
                        manifest_sha256 TEXT NOT NULL,
                        schema_sha256 TEXT NOT NULL,
                        registered_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                        PRIMARY KEY (dataset_uri, version)
                    )
                    """);
        }
        registry = new JdbcLanceSnapshotRegistry(dataSource);
    }

    @Test
    void registerAndListSnapshot() {
        var snapshot = LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/dataset", 1L, "_pangrova/prepared/abc.manifest",
                "aabbccdd", "ccddffee");
        registry.register(snapshot);

        var results = registry.listByDataset("s3://bucket/dataset");
        assertThat(results).hasSize(1);
        assertThat(results.get(0).datasetUri()).isEqualTo("s3://bucket/dataset");
        assertThat(results.get(0).version()).isEqualTo(1L);
        assertThat(results.get(0).manifestPath()).isEqualTo("_pangrova/prepared/abc.manifest");
        assertThat(results.get(0).manifestSha256()).isEqualTo("aabbccdd");
        assertThat(results.get(0).schemaSha256()).isEqualTo("ccddffee");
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
                "s3://bucket/ds", 5L, "path5", "aa55", "bb66"));
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/ds", 2L, "path2", "cc77", "dd88"));
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/ds", 10L, "path10", "ee99", "ff00"));

        var results = registry.listByDataset("s3://bucket/ds");
        assertThat(results).hasSize(3);
        assertThat(results.get(0).version()).isEqualTo(2L);
        assertThat(results.get(1).version()).isEqualTo(5L);
        assertThat(results.get(2).version()).isEqualTo(10L);
    }

    @Test
    void duplicateRegistrationReplaysTheOriginalReceipt() {
        var snapshot = LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/ds", 1L, "path", "aabb", "ccdd");
        var original = registry.register(snapshot);
        var replay = registry.register(snapshot);

        assertThat(replay).isEqualTo(original);
        assertThat(registry.listByDataset("s3://bucket/ds")).hasSize(1);
    }

    @Test
    void conflictingContentForTheSameVersionIsRejected() {
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/ds", 1L, "path-a", "aabb", "ccdd"));
        var conflicting = LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/ds", 1L, "path-b", "eeff", "0011");

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> registry.register(conflicting))
                .isInstanceOf(SnapshotConflictException.class);
        assertThat(registry.listByDataset("s3://bucket/ds").get(0).manifestPath()).isEqualTo("path-a");
    }

    @Test
    void findSingleSnapshotByVersion() {
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/ds", 1L, "path1", "aa", "bb"));
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/ds", 2L, "path2", "cc", "dd"));

        var found = registry.find("s3://bucket/ds", 2L);
        assertThat(found).isPresent();
        assertThat(found.get().version()).isEqualTo(2L);
        assertThat(found.get().manifestPath()).isEqualTo("path2");

        assertThat(registry.find("s3://bucket/ds", 99L)).isEmpty();
    }

    @Test
    void differentDatasetsAreIsolated() {
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/a", 1L, "pathA", "aa", "bb"));
        registry.register(LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                "s3://bucket/b", 1L, "pathB", "cc", "dd"));

        assertThat(registry.listByDataset("s3://bucket/a")).hasSize(1);
        assertThat(registry.listByDataset("s3://bucket/b")).hasSize(1);
        assertThat(registry.listByDataset("s3://bucket/a").get(0).manifestPath()).isEqualTo("pathA");
        assertThat(registry.listByDataset("s3://bucket/b").get(0).manifestPath()).isEqualTo("pathB");
    }
}
