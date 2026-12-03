package org.pangrova.coordinator.materialization;

import java.nio.file.Path;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

class MaterializationFreshnessIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @Test
    void observesCurrentExactSourceWithoutGuessingExpiredOrUnobservedFreshness() throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.exercise(MigratedPostgres.create(), warehouse,
                Optional.of(true), MaterializationRuntimeQualification.SOURCE_FRESHNESS);
    }
}
