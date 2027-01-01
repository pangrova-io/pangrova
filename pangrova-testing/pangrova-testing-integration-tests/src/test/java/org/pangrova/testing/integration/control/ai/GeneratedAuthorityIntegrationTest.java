package org.pangrova.testing.integration.control.ai;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.integration.e2e.fixture.MetaQueryHostScenario;
import org.pangrova.testing.testkit.E2ETest;

import java.nio.file.Path;

@E2ETest
class GeneratedAuthorityIntegrationTest {
    @Test
    void generatedAppendBindsOneDeferredCellWithoutCallingTheProvider(@TempDir Path directory) throws Exception {
        MetaQueryHostScenario.GENERATED_APPEND.verify(directory,
                "PASS original generated head, one exact row and one deferred cell",
                "PASS generated declaration triggered no provider operation");
    }

    @Test
    void replayUsesOnlyTheOriginalProviderResult(@TempDir Path directory) throws Exception {
        MetaQueryHostScenario.EMBEDDING.verify(directory,
                "PASS real provider called once across authenticated replay and restart");
    }
}
