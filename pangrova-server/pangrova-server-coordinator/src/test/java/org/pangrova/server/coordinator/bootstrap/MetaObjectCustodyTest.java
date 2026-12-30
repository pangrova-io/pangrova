package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;

class MetaObjectCustodyTest {
    @Test
    void stageAndDatasetShareTheSamePhysicalVersion() {
        String path = "publications/e9da86d351cf9a7642d8c50195c3f466220911a15c177809bd1161a51e8c5f24/"
                + "33333333-3333-3333-3333-333333333333";
        String backend = "05".repeat(32);
        var version = new ExactObjectRevision(StorageType.S3, backend, path, "v2", 9);
        var key = MetaObjectCustody.physical(version);
        assertThat(HexFormat.of().formatHex(key.toByteArray())).isEqualTo(
                "4a56b75e84ad79bd40af2be97464e7105fcc317f4a497f8010ed87599eea6baf");
        assertThat(MetaObjectCustody.physical(new ExactObjectRevision(StorageType.S3, backend, path, "v2", 1)))
                .isEqualTo(key);
        assertThat(MetaObjectCustody.physical(new ExactObjectRevision(StorageType.S3, backend, path, "v3", 9)))
                .isNotEqualTo(key);
        assertThat(MetaObjectCustody.physical(new ExactObjectRevision(StorageType.OSS, backend, path, "v2", 9)))
                .isNotEqualTo(key);
    }
}
