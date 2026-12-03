package org.pangrova.coordinator.materialization;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.nio.file.Path;
import java.util.Optional;

/** Positive original allocation retirement without inventing an admitted plan or a task. */
@Tag("integration")
class MaterializationAllocationOnlyDrainIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @Test
    void actualFullPreAdmissionFailureRetiresAndReleasesOriginalTarget() throws Exception {
        exercise(MaterializationRuntimeQualification.ALLOCATION_FULL_LOCAL);
    }

    @Test
    void actualPredecessorExitRetiresAndReleasesExactIncrementalRoles() throws Exception {
        exercise(MaterializationRuntimeQualification.ALLOCATION_AFFECTED_RECOVERED);
    }

    @Test
    void positivelyDrainedQuarantinedThreeRoleCandidateReleasesOnlyReadRoles() throws Exception {
        exercise(MaterializationRuntimeQualification.ALLOCATION_AFFECTED_QUARANTINED_LOCAL);
    }

    @Test
    void lostOriginalSdkAcquisitionReceiptKeepsUnknownHoldAndExecution() throws Exception {
        exercise(MaterializationRuntimeQualification.ALLOCATION_UNKNOWN);
    }

    private void exercise(MaterializationRuntimeQualification mode) throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.exercise(MigratedPostgres.create(), warehouse,
                Optional.of(true), mode);
    }
}
