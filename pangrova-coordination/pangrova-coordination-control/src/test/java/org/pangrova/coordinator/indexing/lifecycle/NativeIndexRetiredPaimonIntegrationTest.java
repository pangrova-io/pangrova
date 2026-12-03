package org.pangrova.coordinator.indexing.lifecycle;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;

import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexMaintenanceSourceIntegrationTest.appendPaimon;

/** Actual Paimon retained owner and PostgreSQL automatic Native retirement/resume. */
class NativeIndexRetiredPaimonIntegrationTest extends ContainerTestBase {

    @TempDir
    Path directory;

    @Test
    void actualPaimonRetainedOwnerCanResumeAfterLegitimateRetirement() throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("native_retired_paimon_resume");
        String warehouse = directory.resolve("paimon").toUri().toString();
        var options = new Options();
        options.setString("warehouse", warehouse);
        var name = Identifier.create("db", "items");
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(name, org.apache.paimon.schema.Schema.newBuilder()
                    .column("embedding", DataTypes.ARRAY(DataTypes.FLOAT()))
                    .option("pangrova.vector.dimension.embedding", "3")
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("compaction.min.file-num", "50").build(), false);
            var connector = new PaimonConnectorFactory().create("cat", Map.of("warehouse", warehouse,
                    "temp-dir", directory.resolve("spill").toString()), Optional::empty);
            try (var fixture = new NativeIndexMaintenanceTestFixture(
                    db, connector, directory.resolve("indexes"), "paimon", false)) {
                appendPaimon(catalog.getTable(name));
                var original = fixture.publishCurrent();
                appendPaimon(catalog.getTable(name));
                String target = fixture.actualSnapshotFiles().snapshotId();
                fixture.checker.checkAll();
                fixture.assertRetired(original, "native_source_snapshot_changed");
                try (var enabled = fixture.checker(true, "retired-paimon-enabled")) {
                    enabled.checkAll();
                    fixture.assertRetiredReplacement(original, target, 2);
                }
            }
        }
    }
}
