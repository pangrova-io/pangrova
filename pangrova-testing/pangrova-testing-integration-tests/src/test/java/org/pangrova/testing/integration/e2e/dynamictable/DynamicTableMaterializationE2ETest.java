package org.pangrova.testing.integration.e2e.dynamictable;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.integration.e2e.fixture.MetaQueryHostScenario;
import org.pangrova.testing.testkit.E2ETest;

import java.nio.file.Path;

/**
 * Dynamic Table materialization through the signed production SQL host, MetaServer
 * and independent Worker. The scenario keeps the original ownership, restart,
 * directory and authorization assertions (anonymous 401 / outsider 403) instead
 * of the retired in-process JDBC materialization runtime.
 */
@E2ETest
class DynamicTableMaterializationE2ETest {
    @Test
    void signedMetaDynamicTableLifecyclePersistsAcrossRestartAndRefusesUnauthorizedCallers(
            @TempDir Path directory) throws Exception {
        MetaQueryHostScenario.MATERIALIZATION.verify(directory);
    }
}
