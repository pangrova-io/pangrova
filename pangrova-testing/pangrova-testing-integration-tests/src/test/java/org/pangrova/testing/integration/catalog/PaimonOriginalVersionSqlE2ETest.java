package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.integration.e2e.speculation.IndependentPaimonDatasetSnapshotE2ETest;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

/** SQL and SDK reads must keep the accepted object identity across provider key reuse. */
@E2ETest
@Tag("native-runtime-owner")
class PaimonOriginalVersionSqlE2ETest extends ContainerTestBase {
    @Test
    void readsHistoricalRowsAfterReplacingAllOriginalCatalogObjects() throws Exception {
        IndependentPaimonDatasetSnapshotE2ETest.verifyOriginalObjectVersions();
    }
}
