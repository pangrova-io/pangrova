package org.pangrova.coordinator.feature;

import org.flywaydb.core.Flyway;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.store;

/** Historical published receipts are input data, not output from a future lifecycle writer. */
final class DatasetV197PublicReads {
    private static final String INDEX = "SELECT indexdef FROM pg_indexes WHERE schemaname=current_schema()"
            + " AND indexname='idx_training_dataset_snapshot_read_recovery'";
    private static final String RECEIPTS = "SELECT to_jsonb(r)::text FROM training_dataset_read_leases r ORDER BY owner_fence";

    private DatasetV197PublicReads() {}

    static void verifyUpgrade(DataSource db) throws Exception {
        var historical = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("197").load();
        assertThat(historical.migrate().migrationsExecuted).isEqualTo(183);
        try (var input = Objects.requireNonNull(DatasetV197PublicReads.class.getResourceAsStream(
                "/dataset/v197-public-reads.sql")); var connection = db.getConnection();
                var sql = connection.createStatement()) {
            sql.execute(new String(input.readAllBytes(), StandardCharsets.UTF_8));
        }
        var original = strings(db, RECEIPTS);
        assertThat(original).hasSize(6);
        assertThat(strings(db, "SELECT state FROM training_dataset_read_leases ORDER BY owner_fence"))
                .containsExactly("ACTIVE", "PREPARING", "CLOSING", "ACTIVE", "ACTIVE", "CLOSING");
        assertThat(strings(db, "SELECT read_id FROM training_dataset_read_leases r JOIN execution_anchor a"
                + " ON a.execution_id=r.read_id AND a.owner_id=r.owner_id AND a.owner_incarnation=r.owner_incarnation"
                + " AND a.fencing_token=r.owner_fence")).hasSize(6);
        assertThat(strings(db, "SELECT query_id FROM tenant_concurrency_queries WHERE execution_bound")).hasSize(5);
        assertThat(strings(db, INDEX)).isEmpty();
        var upgraded = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("198").load();
        assertThat(upgraded.migrate().migrationsExecuted).isOne();
        upgraded.validate();
        assertThat(upgraded.migrate().migrationsExecuted).isZero();
        assertThat(strings(db, INDEX)).singleElement().asString().contains("updated_at, read_id", "PUBLIC", "SNAPSHOT", "DRAINED");
        assertThat(strings(db, RECEIPTS)).isEqualTo(original);
        var current = Flyway.configure().dataSource(db).locations("classpath:db/migration").load();
        current.migrate();
        current.validate();
        assertThat(current.migrate().migrationsExecuted).isZero();
        assertThat(strings(db, RECEIPTS)).isEqualTo(original);
        verifyRetirement(db);
    }

    private static void verifyRetirement(DataSource db) throws SQLException {
        Intent intent;
        try (var connection = db.getConnection(); var sql = connection.createStatement();
                var rows = sql.executeQuery("SELECT publication_principal, authorization_scope_bytes"
                        + " FROM training_dataset_lifecycle")) {
            assertThat(rows.next()).isTrue();
            intent = new Intent(rows.getString(1), DeferredAuthorizationScopeCodec.decode(rows.getBytes(2)));
        }
        var reads = store(db, intent, new JdbcExecutionTransactionFence());
        var owners = new JdbcExecutionAnchorStore(db);
        var ids = strings(db, "SELECT read_id FROM training_dataset_read_leases ORDER BY owner_fence");
        var now = Instant.now();
        assertThat(reads.reconcileRetiredSnapshotReads(32, now)).isZero();
        // First limited query and fourth standalone query really retire; the four other receipts must not drain.
        for (var id : List.of(ids.get(0), ids.get(3))) {
            assertThat(owners.releaseLocallyDrainedQuery(owners.current(id).orElseThrow())).isTrue();
        }
        assertThat(reads.reconcileRetiredSnapshotReads(32, now)).isEqualTo(2);
        assertThat(ids.stream().map(id -> reads.findRead("tenant-a", id).orElseThrow().state()).toList())
                .containsExactly(TrainingDatasetReadState.DRAINED, TrainingDatasetReadState.PREPARING, TrainingDatasetReadState.CLOSING,
                        TrainingDatasetReadState.DRAINED, TrainingDatasetReadState.ACTIVE, TrainingDatasetReadState.CLOSING);
        assertThat(reads.reconcileRetiredSnapshotReads(32, now)).isZero();
    }

    private static List<String> strings(DataSource db, String query) throws SQLException {
        try (var connection = db.getConnection(); var sql = connection.prepareStatement(query);
                var rows = sql.executeQuery()) {
            var values = new ArrayList<String>();
            while (rows.next()) values.add(rows.getString(1));
            return List.copyOf(values);
        }
    }
}
