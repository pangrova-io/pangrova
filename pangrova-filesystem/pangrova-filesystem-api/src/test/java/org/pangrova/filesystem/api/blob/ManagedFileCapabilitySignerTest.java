package org.pangrova.filesystem.api.blob;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ManagedFileCapabilitySignerTest {
    @Test
    void existingAiCapabilityIsByteIdenticalAndBindsMimeLengthAndTenant() {
        byte[] key = new byte[32];
        for (int i = 0; i < key.length; i++) key[i] = (byte) i;
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant-a"), "b".repeat(64), 42);
        try (var signer = new ManagedFileCapabilitySigner(key)) {
            String signature = signer.sign(object, "image/png");
            assertThat(signature).isEqualTo("76eae7f40daacae392eeebf91f7e16c7fe382374f7e33243b03c83a5d9b246c1");
            assertThat(signer.sign(object, "image/jpeg")).isNotEqualTo(signature);
            assertThat(signer.sign(new BlobObjectId(object.tenantScope(), object.checksum(), 43), "image/png"))
                    .isNotEqualTo(signature);
            assertThat(signer.sign(new BlobObjectId(Sha256Digests.sha256Hex("tenant-b"), object.checksum(), 42),
                    "image/png")).isNotEqualTo(signature);
            assertThat(signer.governedUri(object, "image/png")).endsWith("/" + signature + "/" + object.checksum());
        }
        var closed = new ManagedFileCapabilitySigner(key);
        closed.close();
        assertThatThrownBy(() -> closed.sign(object, "image/png")).isInstanceOf(IllegalStateException.class);
    }
}
