package org.pangrova.connector.lance.compaction;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;

import static org.assertj.core.api.Assertions.assertThat;

class LanceCompactionStorageRouteTest {
    @Test
    void independentlyQualifiedProviderMustMatchTheExactWarehouseAndTable() {
        assertThat(LanceCompactionStorageRoute.supports(StorageType.S3, "s3://bucket/warehouse",
                "s3://bucket/warehouse/table")).isTrue();
        assertThat(LanceCompactionStorageRoute.supports(StorageType.S3, "s3://bucket/warehouse",
                "s3://bucket/warehouse")).isTrue();
        assertThat(LanceCompactionStorageRoute.supports(StorageType.OSS, "oss://bucket/warehouse",
                "oss://bucket/warehouse/table")).isTrue();
        assertThat(LanceCompactionStorageRoute.supports(StorageType.S3, "oss://bucket/warehouse",
                "oss://bucket/warehouse/table")).isFalse();
        assertThat(LanceCompactionStorageRoute.supports(StorageType.OSS, "oss://bucket/warehouse",
                "oss://other/warehouse/table")).isFalse();
        assertThat(LanceCompactionStorageRoute.supports(StorageType.OSS, "oss://bucket/warehouse",
                "oss://bucket/warehouse-other/table")).isFalse();
        assertThat(LanceCompactionStorageRoute.supports(StorageType.S3, "s3://bucket/warehouse",
                "oss://bucket/warehouse/table")).isFalse();
    }
}
