package org.pangrova.filesystem.api.blob;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BlobObjectIdTest {
    @Test
    void emptyContentHasOneCanonicalIdentityAcrossEveryProvider() {
        String scope = Sha256Digests.sha256Hex("tenant");
        String empty = Sha256Digests.sha256Hex(new byte[0]);
        assertThat(new BlobObjectId(scope, empty, 0).checksum()).isEqualTo(empty);
        assertThatThrownBy(() -> new BlobObjectId(scope, "a".repeat(64), 0))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("canonical SHA-256");
        assertThat(new BlobObjectId(scope, "a".repeat(64), 1).size()).isOne();
    }
}
