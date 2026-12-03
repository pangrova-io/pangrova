package org.pangrova.connector.iceberg;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.nio.file.Path;

/** Required real PostgreSQL and actual OSS V2 + Iceberg SDK component integration. */
class IcebergReservedWriterIntegrationTest extends ContainerTestBase {
    @TempDir Path directory;

    @Test
    @Timeout(120)
    void originalSdkObjectsAndDurableAcknowledgments() throws Exception {
        var postgres = IcebergJdbcTestDatabase.instance();
        IcebergReservedWriterScenario.run(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword(), directory);
    }
}
