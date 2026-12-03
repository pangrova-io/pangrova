package org.pangrova.filesystem.api.profile;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StorageLocationUriTest {
    @Test
    void ordinaryProviderAndLocalLocationsShareStructuralParsing() {
        assertThat(StorageLocationUri.parse("s3://acme/landing").getRawAuthority()).isEqualTo("acme");
        assertThat(StorageLocationUri.parse("oss://acme/landing").getRawPath()).isEqualTo("/landing");
        assertThat(StorageLocationUri.parse("file:///tmp/stage%20space").getRawPath()).isEqualTo("/tmp/stage%20space");
        var s3 = new StorageProfile("s3", StorageType.S3, "acme", "landing", "", "", Map.of(), Map.of());
        var oss = new StorageProfile("oss", StorageType.OSS, "acme", "landing", "", "", Map.of(), Map.of());
        assertThat(s3.matchesUrl("s3://acme/landing/data")).isTrue();
        assertThat(oss.matchesUrl("oss://acme/landing/data")).isTrue();
        assertThat(s3.matchesUrl("oss://acme/landing/data")).isFalse();
        assertThat(oss.matchesUrl("s3://acme/landing/data")).isFalse();
    }

    @Test
    void malformedOrNonLocationUriIsRefusedWithoutEchoingItsContent() {
        for (String invalid : List.of("landing/data", "file:landing", "s3://acme/landing?format=parquet",
                "oss://acme/landing#section")) {
            assertThatThrownBy(() -> StorageLocationUri.parse(invalid))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Invalid storage location URI structure");
        }
    }
}
