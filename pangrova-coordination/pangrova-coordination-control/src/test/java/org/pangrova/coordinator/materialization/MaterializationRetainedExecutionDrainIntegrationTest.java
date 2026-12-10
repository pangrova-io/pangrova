package org.pangrova.coordinator.materialization;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.nio.file.Path;
import java.util.Optional;

class MaterializationRetainedExecutionDrainIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @ParameterizedTest
    @EnumSource(value = MaterializationRuntimeQualification.class,
            names = {"DRAIN_LOCAL", "DRAIN_RECOVERED", "DRAIN_ZERO", "DRAIN_REMOTE_ZERO",
                    "DRAIN_JOURNAL_LOCAL", "DRAIN_JOURNAL_RECOVERED"})
    void retainsOnlyPositiveExactExecutionDrain(MaterializationRuntimeQualification mode) throws Exception {
        // The remote-drain exit observes the control anchor through the shuffle chain's fixed public identities.
        AffectedKeyInsertReadFenceIntegrationTest.exercise(
                MigratedPostgres.createCoLocated("retained-drain"), warehouse, Optional.of(true), mode);
    }
}
