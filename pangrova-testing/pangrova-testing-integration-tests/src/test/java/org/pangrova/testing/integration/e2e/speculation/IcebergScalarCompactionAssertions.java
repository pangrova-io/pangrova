package org.pangrova.testing.integration.e2e.speculation;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Independent clients build on both sides of one real Worker rewrite. */
record IcebergScalarCompactionAssertions(DataSource database, Statement sql) {
    String build(String name, String type, long snapshot) throws Exception {
        sql.execute("CREATE INDEX " + name + " ON lake.db.docs (id) USING " + type);
        return verifyBuild(name, snapshot);
    }

    String verifyBuild(String name, long snapshot) throws Exception {
        var fingerprint = await("published scalar index " + name).atMost(60, TimeUnit.SECONDS)
                .until(() -> publication(name, snapshot), java.util.Objects::nonNull);
        org.slf4j.LoggerFactory.getLogger(IcebergScalarCompactionAssertions.class).info(
                "Iceberg scalar index={} snapshot={} fingerprint={}", name, snapshot, fingerprint);
        try (var rows = sql.executeQuery("SELECT id FROM lake.db.docs WHERE id=9")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(9L);
            assertThat(rows.next()).isFalse();
        }
        return fingerprint;
    }

    void verify(String name, String fingerprint, long snapshot) throws SQLException {
        assertThat(publication(name, snapshot)).isEqualTo(fingerprint);
    }

    private String publication(String name, long snapshot) throws SQLException {
        try (var connection = database.getConnection(); var query = connection.prepareStatement("""
                SELECT d.state,d.stale_reason,p.iceberg_fingerprint,a.snapshot_id,p.state AS pin_state
                FROM index_descriptors d
                LEFT JOIN index_scalar_snapshot_pins p ON p.index_id=d.index_id AND p.generation=d.generation
                LEFT JOIN iceberg_catalog_publications a ON a.fingerprint=p.iceberg_fingerprint
                WHERE d.index_name=? AND d.catalog_name='lake' AND d.schema_name='db' AND d.table_name='docs'
                """)) {
            query.setString(1, name);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || "BUILDING".equals(rows.getString("state"))) return null;
                assertThat(rows.getString("state")).as("Index readiness %s", rows.getString("stale_reason"))
                        .isEqualTo("READY");
                assertThat(rows.getLong("snapshot_id")).isEqualTo(snapshot);
                String fingerprint = rows.getString("iceberg_fingerprint");
                assertThat(fingerprint).matches("[a-f0-9]{64}");
                assertThat(rows.next()).isFalse();
                return fingerprint;
            }
        }
    }
}
