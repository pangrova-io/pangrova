package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class PaimonScalarPinAssertions {
    private PaimonScalarPinAssertions() {}

    static void verifyHistoricalOwner(DataSource db, PaimonRetainedPublication current) throws SQLException {
        var root = current.root();
        String catalog = root.deployment().catalog();
        String schema = root.schema();
        String table = root.table();
        var physical = PaimonServingCatalog.physicalOwner(root);
        var owner = new SnapshotPinOwner(UUID.randomUUID().toString(), 1, "test-original");
        var host = new JdbcPaimonServingCatalog(db, root.deployment());
        var pins = host.scalarIndexPins(root.tenant()).orElseThrow();
        assertThat(current.snapshot()).isGreaterThan(1);
        assertThatThrownBy(() -> pins.pinScalarSnapshot(catalog, schema, table, "1", owner, physical))
                .hasMessageContaining("Missing original Paimon scalar pin attempt");
        try (var c = db.getConnection(); var claim = c.prepareStatement("""
                INSERT INTO index_build_claims(index_id,generation,owner_id,claimed_at,heartbeat_at)
                VALUES (?,1,'test-original',now(),now())
                """); var reserve = c.prepareStatement("""
                INSERT INTO index_scalar_snapshot_pins(index_id,generation,attempt_owner,tenant_id,catalog_name,
                    schema_name,table_name,source_snapshot,state,created_at,updated_at,next_attempt_at,
                    physical_owner_identity) VALUES (?,1,'test-original',?,?,?,?,'1','INTENDED',now(),now(),now(),?)
                """)) {
            claim.setString(1, owner.indexId());
            claim.executeUpdate();
            reserve.setString(1, owner.indexId());
            reserve.setString(2, root.tenant());
            reserve.setString(3, catalog);
            reserve.setString(4, schema);
            reserve.setString(5, table);
            reserve.setString(6, physical.identity());
            reserve.executeUpdate();
        }
        assertThatThrownBy(() -> pins.pinScalarSnapshot(catalog, schema, table, "1", owner,
                new PhysicalSourceOwner("0".repeat(64)))).hasMessageContaining("incarnation changed");
        pins.pinScalarSnapshot(catalog, schema, table, "1", owner, physical);
        var reopened = new JdbcPaimonServingCatalog(db, root.deployment()).scalarIndexPins(root.tenant()).orElseThrow();
        reopened.validateSnapshotPin(catalog, schema, table, "1", owner);
        assertThat(reopened.getSnapshotPinsForIndex(catalog, schema, table, owner.indexId()))
                .containsExactly(new SnapshotPinReference("1", owner));
        assertThatThrownBy(() -> reopened.validateSnapshotPin(catalog, schema, table, "2", owner))
                .hasMessageContaining("Missing original Paimon scalar pin attempt");
        assertThatThrownBy(() -> reopened.unpinScalarSnapshot(catalog, schema, table, "1", owner, physical))
                .hasMessageContaining("Missing original Paimon scalar pin attempt");
        try (var c = db.getConnection();
                var end = c.prepareStatement("DELETE FROM index_build_claims WHERE index_id=?");
                var step = c.prepareStatement("UPDATE index_scalar_snapshot_pins SET state=? WHERE index_id=?")) {
            end.setString(1, owner.indexId());
            assertThat(end.executeUpdate()).isOne();
            step.setString(2, owner.indexId());
            step.setString(1, "DRAINED");
            assertThat(step.executeUpdate()).isOne();
            step.setString(1, "RELEASING");
            assertThat(step.executeUpdate()).isOne();
            reopened.unpinScalarSnapshot(catalog, schema, table, "1", owner, physical);
            reopened.unpinScalarSnapshot(catalog, schema, table, "1", owner, physical);
            assertThat(pins.getSnapshotPinsForIndex(catalog, schema, table, owner.indexId())).isEmpty();
            step.setString(1, "RELEASED");
            assertThat(step.executeUpdate()).isOne();
        }
    }
}
