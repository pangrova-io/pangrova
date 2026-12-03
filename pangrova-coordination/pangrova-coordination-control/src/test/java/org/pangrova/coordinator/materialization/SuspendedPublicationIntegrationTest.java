package org.pangrova.coordinator.materialization;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.nio.file.Path;
import java.util.Optional;

class SuspendedPublicationIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @ParameterizedTest
    @EnumSource(value = MaterializationRuntimeQualification.class, names = {"SUSPENDED_DYNAMIC_READ", "SUSPENDED_MV_READ"})
    void sameHeadRemainsReadableAndSuspendedViewCannotRewrite(MaterializationRuntimeQualification mode) throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.exercise(MigratedPostgres.create(), warehouse, Optional.of(true), mode);
    }
}
