package org.pangrova.testing.integration.e2e.metadata;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.integration.e2e.fixture.MetaQueryHostScenario;
import org.pangrova.testing.testkit.E2ETest;

import java.nio.file.Path;

/** Distinct authors, SQL host and recovery reader must agree on one ordered, versioned roster. */
@E2ETest
class CatalogAuthorityRecoveryE2ETest {
    @Test
    void authenticatedAlterPublishesOneSuccessorAndReopensBothExactRevisions(@TempDir Path directory) throws Exception {
        MetaQueryHostScenario.CATALOG_ALTER.verify(directory,
                "PASS initial catalog revision published through authenticated SDK and MinIO",
                "PASS ALTER original event pair, exact journal versions and physical retirement",
                "PASS independent restart observed revision 2 and every exact MinIO version");
    }
}
