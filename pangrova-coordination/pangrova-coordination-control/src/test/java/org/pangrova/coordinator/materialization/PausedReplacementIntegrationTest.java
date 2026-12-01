package org.pangrova.coordinator.materialization;

import java.nio.file.Path;
import java.util.Optional;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

class PausedReplacementIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @ParameterizedTest
    @EnumSource(value = MaterializationRuntimeQualification.class,
            names = {"PAUSED_REPLACEMENT_DIRECT", "PAUSED_REPLACEMENT_RECOVERY", "PAUSED_REPLACEMENT_STALE"})
    void preservesPauseAndOriginalReservedRevisionAcrossPublicationAndRecovery(MaterializationRuntimeQualification mode)
            throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.exercise(MigratedPostgres.create(), warehouse, Optional.of(true), mode);
    }
}
