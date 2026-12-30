package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.enums.StorageType;

import java.nio.file.Path;

/** Observe each provider's immutable PUT acknowledgment and recover through a new SDK owner. */
@Isolated
class IcebergWriteObjectAuthorityIntegrationTest {
    @Test
    void managedIcebergS3ReceiptAuthority(@TempDir Path directory) throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture -> {
            var wire = fixture.wire();
            new IcebergSdkHistory(StorageType.S3, wire.endpoint(), fixture::provider)
                    .verifyCustody(wire::omitPutVersion,
                            () -> wire.requests().stream().filter(it -> "PUT".equals(it.method())).count());
        });
    }

    @Test
    void managedIcebergOssReceiptAuthority(@TempDir Path directory) throws Exception {
        OssSdkWireFixture.exercise(directory, "custody", fixture -> {
            var wire = fixture.wire();
            new IcebergSdkHistory(StorageType.OSS, wire.endpoint(), fixture::provider)
                    .verifyCustody(wire::omitPutVersion,
                            () -> wire.requests().stream().filter(it -> "PUT".equals(it.method())).count());
        });
    }
}
