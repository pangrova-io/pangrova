package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.integration.e2e.fixture.MetaQueryHostScenario;
import org.pangrova.testing.testkit.E2ETest;

import java.nio.file.Path;

/** A watermark exists only after the real Kafka range and Iceberg publication commit together. */
@E2ETest
class IndependentCdcProcessesE2ETest {
    @Test
    void publicationRetiresOnlyWithTheOriginalWorkerCommitAndRestoresItsWatermark(@TempDir Path directory) throws Exception {
        MetaQueryHostScenario.STREAM_APPEND.verify(directory,
                "PASS Stream SQL stream-new-0 401/403, original and exact replay",
                "PASS Stream SQL stream-new-1 401/403, original and exact replay",
                "PASS Stream SQL stream-new-2 401/403, original and exact replay",
                "PASS Stream SQL stream-new-3 401/403, original and exact replay",
                "PASS Stream SQL stream-new-4 401/403, original and exact replay",
                "PASS Stream SQL stream-restart-0 401/403, original and exact replay",
                "PASS Stream SQL stream-restart-1 401/403, original and exact replay",
                "PASS Kafka enrollment, duplicate, source replacement refusal and retired term",
                "PASS restored stream checkpoint, Kafka offsets, policy and no fabricated progress",
                "PASS restored CDC original, offset, frontier and Iceberg head after publication restart");
    }
}
