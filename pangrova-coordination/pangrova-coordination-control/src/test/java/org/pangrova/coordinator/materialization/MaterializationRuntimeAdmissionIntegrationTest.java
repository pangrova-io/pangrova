package org.pangrova.coordinator.materialization;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.nio.file.Path;

/** The actual control-plane predispatch boundary; no simulated Worker success. */
class MaterializationRuntimeAdmissionIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @Test
    void actualSchedulerPersistsBeforePublishingTheWriteContext() throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.verifyRuntimeAdmission(MigratedPostgres.create(), warehouse);
    }

    @Test
    void reopensOriginalPublishedPhysicalBaseAfterAFurtherIcebergAppend() throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.exercise(MigratedPostgres.create(), warehouse,
                java.util.Optional.of(true), MaterializationRuntimeQualification.ORIGINAL_BASE_REOPEN);
    }

    @Test
    void preservesLinkedIcebergGenerationEvenWithExactCommitEvidence() throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.exercise(MigratedPostgres.create(), warehouse,
                java.util.Optional.of(true), MaterializationRuntimeQualification.ORIGINAL_BASE_LINKED);
    }

    @Test
    void retiresOnlyTheOriginalAdmittedIcebergGeneration() throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.exercise(MigratedPostgres.create(), warehouse,
                java.util.Optional.of(true), MaterializationRuntimeQualification.ORIGINAL_BASE_RETIREMENT);
    }

    @Test
    void affectedKeysUseBothOriginalPhysicalSnapshotsBeforeDispatch() throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.verifyAffectedRuntimeAdmission(MigratedPostgres.create(), warehouse,
                false);
    }

    @Test
    void emptyAffectedMembershipReadsOnlyTheOriginalBaseBeforeDispatch() throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.verifyAffectedRuntimeAdmission(MigratedPostgres.create(), warehouse,
                true);
    }

    @Test
    void durableThreeRoleHoldsSurviveOriginalOwnerAndLegacyCleanup() throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.verifyRetainedHolds(MigratedPostgres.create(), warehouse);
    }
}
