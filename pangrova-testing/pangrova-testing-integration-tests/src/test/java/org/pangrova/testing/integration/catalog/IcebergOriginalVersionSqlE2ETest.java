package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.integration.e2e.fixture.MetaQueryHostScenario;

import java.nio.file.Path;

/** Use the production SQL host, Rust authority, versioned MinIO objects and native Worker. */
class IcebergOriginalVersionSqlE2ETest {
    @Test
    void initialMetadataSurvivesIndependentRestart(@TempDir Path directory) throws Exception {
        MetaQueryHostScenario.ICEBERG_CREATE.verify(directory,
                "PASS Iceberg CREATE retained the original version through independent restart");
    }

    @Test
    void workerReadsOriginalSnapshotAfterReplacingAllCurrentKeys(@TempDir Path directory) throws Exception {
        MetaQueryHostScenario.QUALITY_WORKER.verify(directory,
                "PASS all five current Iceberg keys replaced after authoritative publication",
                "PASS managed read policy matches exact version, snapshot and complete column roster",
                "PASS SQL quality identity matches exact native Iceberg metadata UUID",
                "PASS five drained windows and one two-rule original after replay");
    }
}
