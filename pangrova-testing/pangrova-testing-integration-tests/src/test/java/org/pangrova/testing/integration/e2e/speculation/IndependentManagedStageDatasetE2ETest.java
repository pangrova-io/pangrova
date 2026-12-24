package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;

/** Reuses the actual Native Stage importer and original exact managed receipt; no synthetic publication insertion. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentManagedStageDatasetE2ETest extends ContainerTestBase {
    @Test
    void actualManagedStagePublicationEnablesOriginalDatasetWindowAndFlight(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        try (var storage = IndependentStageStorage.frozenManagedDataset();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            try {
                IndependentFrozenStageNativePublication.exercise(directory, storage, processes, true);
                storage.requireOriginalTraffic();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Managed Stage Dataset diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

}
