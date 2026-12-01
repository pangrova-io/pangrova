package org.pangrova.connector.lance;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PostgreSQL lifecycle and independent official SDK historical snapshot evidence. */
class LanceRetainedSourceAuthorityTest {
    @TempDir Path warehouse;

    @Test
    void physicalSelectorPinsRequireTheSameLiveGenerationAndVisibleVersion() throws Exception {
        var source = MigratedPostgres.create();
        var fixture = LancePublishedSchemaEvolutionAuthorityTest.openRetentionFixture(source, warehouse);
        var catalog = fixture.catalog();
        var first = fixture.first();
        var next = fixture.later();
        var key = first.table().key();
        var owner = new SnapshotPinOwner("fixture-index", 1, "retained-attempt");
        var physical = physicalIdentity(first.table());
        assertThat(catalog.pinRetainedSnapshot(key, 1, physical, owner).reference().membershipId())
                .isEqualTo(first.reference().membershipId());
        LancePublishedSchemaEvolutionAuthorityTest.installPendingRetentionFixture(source, fixture);
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            assertThatThrownBy(() -> statement.executeUpdate("""
                    INSERT INTO managed_source_retained_snapshot_pins
                        (catalog_name,catalog_incarnation,tenant_id,table_id,published_version,fingerprint,
                         owner_namespace,owner_generation,owner_attempt)
                    SELECT catalog_name,catalog_incarnation,tenant_id,table_id,published_version,fingerprint,
                           'fixture-pending',0,'pending'
                    FROM managed_source_publications WHERE state='PREPARING'
                    """)).hasMessageContaining("original accepted publication");
        }

        // Disposable same-ID metadata fixtures for a different generation and a lower visible head.
        // They must not permit a new acquisition or validation of a now-invisible retained publication.
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("UPDATE managed_source_heads SET generation=2");
            assertThatThrownBy(() -> catalog.validateRetainedSnapshot(key, 1, physical, owner))
                    .hasMessageContaining("incarnation is no longer visible");
            assertThatThrownBy(() -> catalog.validateRetainedSnapshot(key,
                    SourceRetentionIdentity.from(first.reference()), owner))
                    .hasMessageContaining("incarnation is no longer visible");
            statement.executeUpdate("UPDATE managed_source_heads SET generation=1,visible_version=1");
            assertThatThrownBy(() -> catalog.pinRetainedSnapshot(key, 2, physicalIdentity(next.table()),
                    new SnapshotPinOwner("fixture-index", 2, "later-attempt")))
                    .hasMessageContaining("incarnation is no longer visible");
        }
        assertThat(catalog.validateRetainedSnapshot(key, 1, physical, owner).reference().membershipId())
                .isEqualTo(first.reference().membershipId());
        catalog.unpinRetainedSnapshot(key, SourceRetentionIdentity.from(first.reference()), owner);
    }

    @Test
    void v193UpgradePreservesExactOwnerTombstonesAcrossCatalogRouteChanges() throws Exception {
        var source = SharedPostgres.isolatedDataSource();
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("193").load().migrate();
        var fixture = LancePublishedSchemaEvolutionAuthorityTest.openRetentionFixture(source, warehouse);
        var deployment = fixture.deployment();
        var original = fixture.catalog();
        var accepted = fixture.first();
        var expected = SourceRetentionIdentity.from(accepted.reference());
        var key = accepted.table().key();
        var owner = SnapshotPinOwner.forTrainingDataset("a".repeat(64));
        var legacy = new SnapshotPinOwner("fixture-index", 1, "legacy-route");
        var retired = SnapshotPinOwner.forTrainingDataset("b".repeat(64));
        original.pinRetainedSnapshot(key, expected, owner);
        original.pinRetainedSnapshot(key, 1, physicalIdentity(accepted.table()), legacy);
        // Exact terminal release of a fixture owner whose initial pin acknowledgement was uncertain.
        original.unpinRetainedSnapshot(key, expected, retired);
        var retainedTime = pinTimes(source, owner);
        var retiredTime = pinTimes(source, retired);
        assertThat(retainedTime.released()).isNull();
        assertThat(retiredTime.released()).isNotNull();

        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        assertThat(pinTimes(source, owner)).isEqualTo(retainedTime);
        assertThat(pinTimes(source, retired)).isEqualTo(retiredTime);
        Path moved = Files.createDirectories(warehouse.resolve("different-route"));
        var denied = withWarehouse(source, deployment, 2, moved, "another-tenant");
        assertThatThrownBy(() -> denied.unpinRetainedSnapshot(key, expected, owner))
                .isInstanceOf(SecurityException.class);
        assertThat(pinTimes(source, owner)).isEqualTo(retainedTime);

        var reconfigured = withWarehouse(source, deployment, 3, moved, key.tenant());
        assertThatThrownBy(() -> reconfigured.validateRetainedSnapshot(key, expected, owner))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> reconfigured.unpinRetainedSnapshot(key, 1, physicalIdentity(accepted.table()), legacy))
                .isInstanceOf(SecurityException.class);
        var differentManifest = new SourceRetentionIdentity(expected.version(), expected.membershipId(),
                "c".repeat(64), expected.schemaSha256());
        assertThatThrownBy(() -> reconfigured.unpinRetainedSnapshot(key, differentManifest, owner))
                .hasMessageContaining("proof differs");
        // This fixture models the upper lifecycle's exact owner terminal acknowledgement. No SDK I/O occurs here.
        reconfigured.unpinRetainedSnapshot(key, expected, owner);
        var released = pinTimes(source, owner);
        assertThat(released.pinned()).isEqualTo(retainedTime.pinned());
        assertThat(released.released()).isNotNull();
        reconfigured.unpinRetainedSnapshot(key, expected, owner);
        assertThat(pinTimes(source, owner)).isEqualTo(released);
        assertThat(pinTimes(source, legacy).released()).isNull();

        var restored = withWarehouse(source, deployment, 4, warehouse, key.tenant());
        assertThatThrownBy(() -> restored.pinRetainedSnapshot(key, expected, owner))
                .hasMessageContaining("owner has no active pin");
        restored.unpinRetainedSnapshot(key, 1, physicalIdentity(accepted.table()), legacy);
        requireImmutablePinEvidence(source, expected);
        assertThat(pinTimes(source, owner)).isEqualTo(released);
        assertThat(pinTimes(source, retired)).isEqualTo(retiredTime);
        assertThat(restored.snapshot(accepted.table()).reference().manifestSha256())
                .containsExactly(accepted.reference().manifestSha256());
        assertThat(restored.load(key).orElseThrow().version()).isEqualTo(2);
    }

    private static void requireImmutablePinEvidence(DataSource source, SourceRetentionIdentity identity)
            throws Exception {
        // Only ordinary integrity checks in the temporary database: attempted metadata mutations must be rejected.
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            assertThatThrownBy(() -> statement.executeUpdate(
                    "UPDATE managed_source_retained_snapshot_pins SET released_at=NULL WHERE released_at IS NOT NULL"))
                    .hasMessageContaining("immutable");
            assertThatThrownBy(() -> statement.executeUpdate(
                    "UPDATE managed_source_retained_snapshot_pins SET owner_attempt='different'"))
                    .hasMessageContaining("immutable");
            assertThatThrownBy(() -> statement.executeUpdate(
                    "DELETE FROM managed_source_retained_snapshot_pins"))
                    .hasMessageContaining("immutable");
            assertThatThrownBy(() -> statement.execute("TRUNCATE managed_source_retained_snapshot_pins"))
                    .hasMessageContaining("immutable");
        }
        try (var connection = source.getConnection(); var update = connection.prepareStatement(
                "UPDATE managed_source_publications SET manifest_sha256=decode(repeat('ef',32),'hex') "
                        + "WHERE fingerprint=?")) {
            update.setString(1, identity.membershipId());
            assertThatThrownBy(update::executeUpdate).hasMessageContaining("immutable");
        }
    }

    private static TableIdentity physicalIdentity(SourceTableState table) {
        return new TableIdentity("LANCE", table.tableId(), table.datasetUri(), HexFormat.of().formatHex(table.schemaSha256()));
    }

    private static JdbcManagedSourceCatalog withWarehouse(DataSource source, SourceCatalogDeployment previous,
            long revision, Path route, String tenant) throws Exception {
        try (var connection = source.getConnection(); var update = connection.prepareStatement(
                "UPDATE catalog_definitions SET revision=?,properties=?::jsonb,allowed_tenants=?::jsonb WHERE name=?")) {
            update.setLong(1, revision);
            update.setString(2, LanceOutputHandleCodec.MAPPER.writeValueAsString(Map.of("warehouse", route.toString())));
            update.setString(3, LanceOutputHandleCodec.MAPPER.writeValueAsString(List.of(tenant)));
            update.setString(4, previous.catalog());
            assertThat(update.executeUpdate()).isOne();
        }
        var deployment = new SourceCatalogDeployment(previous.catalog(), previous.incarnation(), revision);
        return new JdbcManagedSourceCatalog(source, deployment,
                ignored -> { throw new AssertionError("Retained owner release has no execution or SDK access"); },
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection c, String principal, Set<String> names) {
                        throw new AssertionError();
                    }
                    @Override public void requireCurrent(Connection c, String principal, List<ModelSnapshot> expected) {
                        throw new AssertionError();
                    }
                }, (connection, principal, scope) -> { throw new AssertionError(); });
    }

    private record PinTimes(java.time.Instant pinned, java.time.Instant released) { }

    private static PinTimes pinTimes(DataSource source, SnapshotPinOwner owner) throws Exception {
        try (var connection = source.getConnection(); var query = connection.prepareStatement(
                "SELECT pinned_at,released_at FROM managed_source_retained_snapshot_pins WHERE owner_namespace=? "
                        + "AND owner_generation=? AND owner_attempt=?")) {
            query.setString(1, owner.indexId());
            query.setInt(2, owner.generation());
            query.setString(3, owner.attemptId());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                var released = row.getTimestamp(2);
                return new PinTimes(row.getTimestamp(1).toInstant(), released == null ? null : released.toInstant());
            }
        }
    }

}
