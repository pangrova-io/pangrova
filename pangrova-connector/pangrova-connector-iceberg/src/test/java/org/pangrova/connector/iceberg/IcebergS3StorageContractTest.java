package org.pangrova.connector.iceberg;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergS3StorageContractTest {
    private static final String ROOT = "s3://bucket/warehouse";
    private static final Map<String, String> CONFIG = Map.of(
            "warehouse", ROOT, "type", "jdbc", "uri", "jdbc:postgresql://fixture",
            "native.storage.s3.endpoint", "https://storage.example.com", "native.storage.s3.region", "us-east-1",
            "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true",
            "native.storage.s3.access-key", "test-access", "native.storage.s3.secret-key", "test-secret");

    @Test
    void acceptsOnlyExactWarehouseChildrenAndDirectoryBoundaries() {
        assertThat(IcebergS3Storage.requireObject(ROOT, ROOT + "/index/a")).isEqualTo(ROOT + "/index/a");
        assertThat(IcebergS3Storage.requireDirectory(ROOT, ROOT + "/index")).isEqualTo(ROOT + "/index/");
        assertThat(IcebergS3Storage.requireDirectory(ROOT, ROOT)).isEqualTo(ROOT + "/");
        for (String bad : List.of("s3://other/warehouse/a", "s3://bucket/warehouse-sibling/a",
                ROOT + "/a/../b", ROOT + "/a%2fb", ROOT + "/a?x=b", ROOT + "/a//b", ROOT)) {
            assertThatThrownBy(() -> IcebergS3Storage.requireObject(ROOT, bad)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> IcebergS3Storage.requireDirectory(ROOT, ROOT + "-sibling"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void requiresExplicitCredentialsAndCannotSelectAmbientSdkOrOtherCatalog() {
        assertThatCode(() -> IcebergS3Storage.validate(CONFIG)).doesNotThrowAnyException();
        var alternate = new HashMap<>(CONFIG);
        alternate.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        assertThatThrownBy(() -> IcebergS3Storage.validate(alternate)).hasMessageContaining("only native.storage");
        alternate.remove("io-impl");
        alternate.put("type", "rest");
        assertThatThrownBy(() -> IcebergS3Storage.validate(alternate)).hasMessageContaining("JDBC");
        alternate.put("type", "jdbc");
        alternate.remove("native.storage.s3.secret-key");
        assertThatThrownBy(() -> IcebergS3Storage.validate(alternate)).hasMessageContaining("secret-key");
    }

    @Test
    void restCannotReadImplicitS3OrVendedObjectStorageScheme() {
        assertThat(IcebergRestCatalogWithoutImplicitS3.requireHadoopLocation("/tmp/metadata"))
                .isEqualTo("/tmp/metadata");
        assertThat(IcebergRestCatalogWithoutImplicitS3.requireHadoopLocation("hdfs://cluster/path"))
                .isEqualTo("hdfs://cluster/path");
        for (String path : List.of(ROOT + "/a", "s3a://bucket/a", "https://bucket.example/a", "oss://bucket/a")) {
            assertThatThrownBy(() -> IcebergRestCatalogWithoutImplicitS3.requireHadoopLocation(path))
                    .hasMessageContaining("only explicit local or Hadoop");
        }
    }
}
