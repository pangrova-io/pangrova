package org.pangrova.connector.iceberg;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.nio.file.Path;

/** PostgreSQL pointer-CAS qualification of the same exact CDC fragment lifecycle. */
class IcebergCdcPartitionJdbcIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @Test
    void exactPartitionedMutationReplayAndConflictOnJdbcCatalog() throws Exception {
        var postgres = IcebergJdbcTestDatabase.instance();
        IcebergCdcPartitionMutationTest.verifyJdbc(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword(), warehouse);
    }
}
