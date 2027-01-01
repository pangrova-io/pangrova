package org.pangrova.testing.integration.e2e.materializedview;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.integration.e2e.fixture.MetaQueryHostScenario;
import org.pangrova.testing.testkit.E2ETest;

import java.nio.file.Path;

/**
 * Materialized View creation, genuine Native refresh, exact refresh history and
 * authorization through the signed production SQL host and MetaServer. The
 * scenario preserves the original generation identity and history across restart.
 */
@E2ETest
class MaterializedViewMaterializationE2ETest {
    @Test
    void signedMetaMaterializedViewRefreshHistoryAndAuthorizationSurviveRestart(
            @TempDir Path directory) throws Exception {
        MetaQueryHostScenario.MATERIALIZATION_REFRESH.verify(directory);
    }
}
