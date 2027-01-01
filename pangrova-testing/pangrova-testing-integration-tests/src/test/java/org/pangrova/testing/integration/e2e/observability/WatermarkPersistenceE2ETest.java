package org.pangrova.testing.integration.e2e.observability;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.integration.e2e.fixture.MetaQueryHostScenario;
import org.pangrova.testing.testkit.E2ETest;

import java.nio.file.Path;

/** An enrolled stream without a committed Kafka interval must never acquire a fabricated watermark. */
@E2ETest
class WatermarkPersistenceE2ETest {
    @Test
    void emptyFrontierAndPolicySurviveDefinitionReplayAndRestart(@TempDir Path directory) throws Exception {
        MetaQueryHostScenario.STREAM.verify(directory,
                "PASS Stream SQL stream-new-0 401/403, original and exact replay",
                "PASS Stream SQL stream-new-1 401/403, original and exact replay",
                "PASS Stream SQL stream-new-2 401/403, original and exact replay",
                "PASS Stream SQL stream-new-3 401/403, original and exact replay",
                "PASS Stream SQL stream-new-4 401/403, original and exact replay",
                "PASS Stream SQL stream-restart-0 401/403, original and exact replay",
                "PASS Stream SQL stream-restart-1 401/403, original and exact replay",
                "PASS Kafka enrollment, duplicate, source replacement refusal and retired term",
                "PASS restored stream checkpoint, Kafka offsets, policy and no fabricated progress");
    }
}
