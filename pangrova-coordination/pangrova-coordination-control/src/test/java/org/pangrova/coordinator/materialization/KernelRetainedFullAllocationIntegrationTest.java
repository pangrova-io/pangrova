package org.pangrova.coordinator.materialization;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import java.nio.file.Path;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class KernelRetainedFullAllocationIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @ParameterizedTest
    @EnumSource(value = MaterializationRuntimeQualification.class,
            names = {"KERNEL_RETAINED_PLAN_FAILURE", "KERNEL_RETAINED_EXECUTION_FAILURE"})
    void exactKernelAllocationPreservesActualOriginalDrain(MaterializationRuntimeQualification mode) throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.exercise(MigratedPostgres.create(), warehouse, Optional.of(true), mode);
    }

    @Test
    void positivelyDrainedHistoricalQuarantineUpgradesWithoutRewritingOriginalEvidence() throws Exception {
        var db = SharedPostgres.isolatedDataSource();
        var previous = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("231").load();
        assertThat(previous.migrate().migrationsExecuted).isEqualTo(217);
        AffectedKeyInsertReadFenceIntegrationTest.exercise(db, warehouse, Optional.of(true),
                MaterializationRuntimeQualification.KERNEL_RETAINED_EXECUTION_FAILURE_UPGRADE);
    }

    @Test
    void admittedQuarantineRemainsHeldEvenAfterPositiveExecutionDrain() throws Exception {
        AffectedKeyInsertReadFenceIntegrationTest.exercise(MigratedPostgres.create(), warehouse, Optional.of(true),
                MaterializationRuntimeQualification.ADMITTED_QUARANTINED_HOLDS);
    }
}
