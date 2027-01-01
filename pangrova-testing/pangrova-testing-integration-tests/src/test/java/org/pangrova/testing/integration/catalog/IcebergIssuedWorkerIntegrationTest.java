package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.integration.e2e.fixture.MetaQueryHostScenario;

import java.nio.file.Path;

/** Exercise issued writes and recover the exact execution under a second enrolled Coordinator. */
class IcebergIssuedWorkerIntegrationTest {
    private static final String PROOF = "PASS independent coordinator original INSERT HTTP 401, outsider 404, "
            + "missing ticket 404, original proof twice recovered and drained";

    @Test
    void acknowledgedWriteReopensCommittedOriginals(@TempDir Path directory) throws Exception {
        MetaQueryHostScenario.QUALITY_WRITE_WARNING.verify(directory,
                "PASS WARNING exact write originals and authenticated restart", PROOF);
    }

    @Test
    void rejectedWriteKeepsPreviousHeadAndRecoversTheOriginalFailure(@TempDir Path directory) throws Exception {
        MetaQueryHostScenario.QUALITY_WRITE_ERROR.verify(directory,
                "PASS ERROR exact write originals and authenticated restart", PROOF);
    }
}
