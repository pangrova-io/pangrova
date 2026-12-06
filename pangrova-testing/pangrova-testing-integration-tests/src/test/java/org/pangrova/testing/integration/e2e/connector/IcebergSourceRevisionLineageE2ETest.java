package org.pangrova.testing.integration.e2e.connector;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.api.lineage.DatasetRef;
import org.pangrova.governance.api.lineage.LineageBackend;
import org.pangrova.governance.api.lineage.LineageEvent;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The terminal lineage of a real Iceberg read reports the exact snapshot its dispatched splits
 * pinned, joined through the production emitter rather than a unit-level collaborator.
 */
@DisplayName("Iceberg source-revision lineage E2E")
class IcebergSourceRevisionLineageE2ETest extends SqlE2ETestBase {
    private static final String CATALOG = "lineage_revision";
    private static final String SCHEMA = "default";
    /** The connector identity every Iceberg wire split publishes. */
    private static final String ICEBERG_CONNECTOR_ID = "iceberg";

    private CapturingLineageBackend backend;
    private String tableName;

    @Override protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal(CATALOG, SCHEMA, icebergWarehouse().toString()));
    }

    @BeforeEach void installLineageEmitter() {
        tableName = "lineage_" + UUID.randomUUID().toString().replace("-", "");
        backend = new CapturingLineageBackend();
        configureLineageBackend(backend);
    }

    @AfterEach void releaseLineageEmitter() {
        try {
            if (tableName != null) sqlRunner.executeDdl("DROP TABLE IF EXISTS " + table());
        } finally {
            backend = null;
            clearLineageBackend();
        }
    }

    private String table() { return CATALOG + "." + SCHEMA + "." + tableName; }

    /** The same table the coordinator reads, loaded directly from the local Hadoop warehouse. */
    private Table sdkTable() {
        return new HadoopTables(new Configuration()).load(
                icebergWarehouse().resolve(SCHEMA).resolve(tableName).toString());
    }

    /** The first terminal completion that reports an actual revision for the read table. */
    private Optional<SourceSnapshot> observedRevision() {
        return backend.events.stream()
                .filter(event -> event.eventType() == LineageEventType.COMPLETE)
                .flatMap(event -> event.inputDatasets().stream())
                .filter(dataset -> table().equals(dataset.name()))
                .map(DatasetRef::sourceSnapshot)
                .filter(Objects::nonNull)
                .findFirst();
    }

    // behaviour: lineage.source-revision-identity
    @Test
    @DisplayName("terminal lineage input reports the snapshot the scan actually read")
    void terminalLineageInputReportsTheReadSnapshot() {
        sqlRunner.executeDdl("CREATE TABLE " + table() + " (id BIGINT, label VARCHAR)");
        sqlRunner.execute("INSERT INTO " + table() + " (id, label) VALUES (1, 'alice'), (2, 'bob')");

        long readSnapshot = sdkTable().currentSnapshot().snapshotId();
        // The table's own snapshot metadata is the independent oracle: the pinned revision must be
        // a committed snapshot of this table, not a value the lineage layer invented.
        assertThat(sqlRunner.execute("SELECT snapshot_id FROM " + table() + "$snapshots"))
                .extracting(row -> row.getLong("snapshot_id")).contains(readSnapshot);

        assertThat(sqlRunner.execute("SELECT id, label FROM " + table() + " ORDER BY id"))
                .extracting(row -> row.getLong("id"), row -> row.getString("label"))
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(1L, "alice"),
                        org.assertj.core.groups.Tuple.tuple(2L, "bob"));

        await("terminal lineage source revision for " + table())
                .atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofMillis(100))
                .until(() -> observedRevision().isPresent());

        var observed = observedRevision().orElseThrow();
        assertThat(observed.identity()).isEqualTo(Long.toString(readSnapshot));
        assertThat(observed.connectorId()).isEqualTo(ICEBERG_CONNECTOR_ID);
    }

    /** In-memory lineage backend that captures every event the scenario emitter delivers. */
    private static final class CapturingLineageBackend implements LineageBackend {
        private final CopyOnWriteArrayList<LineageEvent> events = new CopyOnWriteArrayList<>();

        @Override
        public void send(LineageEvent event) {
            events.add(event);
        }

        @Override
        public void close() {}
    }
}
