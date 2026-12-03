package org.pangrova.testing.integration.e2e.connector;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergManifestSnapshotE2ETest extends SqlE2ETestBase {
    private static final String CATALOG = "manifest_time";

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal(CATALOG, "default", icebergWarehouse().toString()));
    }

    @Test
    void historicalMetadataMatchesTheSelectedSdkManifestGraph() throws Exception {
        String name = "versions_" + UUID.randomUUID().toString().replace("-", "");
        String sqlTable = CATALOG + ".default." + name;
        sqlRunner.executeDdl("CREATE TABLE " + sqlTable + " (id BIGINT) TBLPROPERTIES ('format-version' = '3')");
        try {
            sqlRunner.execute("INSERT INTO " + sqlTable + " VALUES (10)");
            Table table = new HadoopTables(new Configuration()).load(
                    icebergWarehouse().resolve("default").resolve(name).toString());
            Snapshot old = table.currentSnapshot();
            sqlRunner.execute("INSERT INTO " + sqlTable + " VALUES (20), (30)");
            table.refresh();
            assertMetadata(sqlTable, table, old, 1);
            assertMetadata(sqlTable, table, table.currentSnapshot(), 3);
            assertThatThrownBy(() -> sqlRunner.execute("SELECT path FROM " + sqlTable
                    + "$manifests FOR VERSION AS OF " + Long.MAX_VALUE)).hasStackTraceContaining("snapshot");
        } finally {
            sqlRunner.executeDdl("DROP TABLE IF EXISTS " + sqlTable);
        }
    }

    private void assertMetadata(String sqlTable, Table table, Snapshot snapshot, long records) throws Exception {
        String version = " FOR VERSION AS OF " + snapshot.snapshotId();
        var manifests = new HashMap<String, Long>();
        snapshot.allManifests(table.io()).forEach(file -> manifests.put(file.path(), file.length()));
        var rows = sqlRunner.execute("SELECT path, length FROM " + sqlTable + "$manifests" + version);
        assertThat(rows).hasSize(manifests.size());
        rows.forEach(row -> assertThat(manifests.remove(row.getString("path"))).isEqualTo(row.getLong("length")));
        assertThat(manifests).isEmpty();

        var files = new HashSet<String>();
        try (var tasks = table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()) {
            for (var task : tasks) files.add(task.file().location());
        }
        assertThat(sqlRunner.execute("SELECT file_path FROM " + sqlTable + "$files" + version))
                .extracting(row -> row.getString("file_path")).containsExactlyInAnyOrderElementsOf(files);
        assertThat(sqlRunner.execute("SELECT data_file FROM " + sqlTable + "$entries" + version))
                .extracting(row -> ((Map<?, ?>) row.getRaw("data_file")).get("file_path").toString())
                .containsExactlyInAnyOrderElementsOf(files);
        assertThat(sqlRunner.execute("SELECT record_count FROM " + sqlTable + "$partitions" + version))
                .singleElement().satisfies(row -> assertThat(row.getLong("record_count")).isEqualTo(records));
    }
}
