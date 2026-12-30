package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Scope;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class PaimonExactSchemaReceiptTest {
    @ParameterizedTest
    @EnumSource(value = StorageType.class, names = {"S3", "OSS"})
    void exactSchemaUsesItsOriginalProviderOnly(StorageType provider) {
        String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
        var scope = new Scope("1".repeat(64), scheme + "://bucket/table");
        String path = scope.tableRoot() + "/schema/schema-0";
        String digest = "2".repeat(64);
        var receipt = new Receipt(scope.namespaceId(), path, "original-v", 13, digest);
        var read = PaimonSchemaReceipt.original(scope, receipt, digest);
        assertThat(read.uri()).isEqualTo(path);
        assertThat(read.revision().provider()).isEqualTo(provider);
        assertThat(read.revision().objectKey()).isEqualTo("table/schema/schema-0");
        assertThat(read.revision().versionId()).isEqualTo("original-v");
        assertThat(read.revision().scopeSha256()).isEqualTo(scope.namespaceId());
        assertThatThrownBy(() -> PaimonSchemaReceipt.original(scope, receipt, "3".repeat(64)))
                .isInstanceOf(RuntimeException.class);
        for (var different : java.util.List.of(
                new Receipt("3".repeat(64), path, "original-v", 13, digest),
                new Receipt(scope.namespaceId(), path.replace(scheme + ":", provider == StorageType.S3 ? "oss:" : "s3:"), "original-v", 13, digest),
                new Receipt(scope.namespaceId(), path.replace("/table/", "/table2/"), "original-v", 13, digest),
                new Receipt(scope.namespaceId(), path.replace("://bucket/", "://other/"), "original-v", 13, digest))) {
            assertThatThrownBy(() -> PaimonSchemaReceipt.original(scope, different, digest)).isInstanceOf(IllegalArgumentException.class);
        }
    }
}
