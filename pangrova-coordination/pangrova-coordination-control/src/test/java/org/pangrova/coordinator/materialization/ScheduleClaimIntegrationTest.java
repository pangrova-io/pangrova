package org.pangrova.coordinator.materialization;

import java.nio.file.Path;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

class ScheduleClaimIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @Test
    void originalClaimMustOwnReservationAndItsOwnSettlement() throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.exercise(MigratedPostgres.create(), warehouse, Optional.of(true),
                MaterializationRuntimeQualification.SCHEDULE_CLAIM);
    }

    @Test
    void publishedCommandSurvivesAnOrdinaryCallbackAcknowledgementFailure() throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.exercise(MigratedPostgres.create(), warehouse, Optional.of(true),
                MaterializationRuntimeQualification.SCHEDULE_CALLBACK_FAILURE);
    }

    @Test
    void recoveredPublicationReclaimsTheOriginalDueCommandWithoutReexecution() throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.exercise(MigratedPostgres.create(), warehouse, Optional.of(true),
                MaterializationRuntimeQualification.SCHEDULE_CLAIM_RECOVERY);
    }
}
