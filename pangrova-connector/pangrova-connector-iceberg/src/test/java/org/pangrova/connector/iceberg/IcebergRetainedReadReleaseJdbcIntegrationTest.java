package org.pangrova.connector.iceberg;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.nio.file.Path;

/** Genuine JDBC metadata-location CAS against a local temporary Iceberg warehouse. */
class IcebergRetainedReadReleaseJdbcIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @Test
    void originalFullEligibilityRequiresTheActualJdbcReleaseCohort() throws Exception {
        var postgres = IcebergJdbcTestDatabase.instance();
        IcebergRetainedReadReleaseTest.verifyPublicOriginalFullEligibility(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword(), warehouse);
    }

    @Test
    void reobservesOriginalTagAbsenceAfterSnapshotExpiry() throws Exception {
        var postgres = IcebergJdbcTestDatabase.instance();
        IcebergRetainedReadReleaseTest.verifyJdbcReplay(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword(), warehouse);
    }

    @Test
    void exactMetadataConflictAndConcurrentIndependentCatalogs() throws Exception {
        var postgres = IcebergJdbcTestDatabase.instance();
        IcebergRetainedReadReleaseTest.verifyJdbcConcurrent(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword(), warehouse);
    }
}
