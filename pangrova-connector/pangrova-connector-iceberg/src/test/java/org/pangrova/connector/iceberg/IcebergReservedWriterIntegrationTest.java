package org.pangrova.connector.iceberg;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

/** Durable receipts and actual OSS V2 + Iceberg SDK component integration. */
class IcebergReservedWriterIntegrationTest {
    @TempDir Path directory;

    @Test
    @Timeout(120)
    void originalSdkObjectsAndDurableAcknowledgments() throws Exception {
        IcebergReservedWriterScenario.run(directory);
    }
}
