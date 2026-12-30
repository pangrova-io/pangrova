package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.enums.StorageType;

import java.nio.file.Path;

/** The existing accepted Java metadata route uses the original immutable OSS versions. */
@Isolated
class IcebergOssRetainedQualificationIntegrationTest {
    @TempDir Path directory;

    @Test
    @Timeout(180)
    void exactHistoricalSdkMetadataAndSplitsReopenWithoutNativeServingAdmission() throws Exception {
        OssSdkWireFixture.exercise(directory, "history", fixture ->
                new IcebergSdkHistory(StorageType.OSS, fixture.wire().endpoint(), fixture::provider)
                        .verify(2, true, true));
    }
}
