package org.pangrova.filesystem.api.blob;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.util.UUID;
import java.util.Map;
import java.util.Base64;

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

    @Test
    void selectedExactReferenceUsesItsOwnOpaqueCanonicalDomainAndImmutableRevision() {
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant-a"), "b".repeat(64), 42);
        UUID publication = UUID.randomUUID();
        var selected = new ManagedFileRevision(publication, object, "image/png",
                new ExactObjectRevision(StorageType.OSS, "c".repeat(64), "managed/object", "original", 42));
        UUID generation = UUID.randomUUID();
        try (var signer = new ManagedFileCapabilitySigner(new byte[32]);
                var keys = ManagedFileCapabilityKeyring.resolve(generation, Map.of(generation, "fixture"),
                        ref -> Base64.getEncoder().encodeToString(new byte[32]))) {
            var exact = keys.exactReference(selected);
            assertThat(exact.keyGeneration()).isEqualTo(generation);
            assertThat(exact.uri()).startsWith("pangrova-blob://exact/").doesNotContain("managed/object", "original");
            assertThat(ExactManagedFileReference.parse(exact.uri(), exact.mimeType(),
                    exact.object().size(), exact.object().checksum())).isEqualTo(exact);
            keys.requireExactReference(exact, selected);
            assertThat(exact.capability()).isNotEqualTo(signer.sign(object, "image/png"));
            var next = new ManagedFileRevision(publication, object, "image/png",
                    new ExactObjectRevision(StorageType.OSS, "c".repeat(64), "managed/object", "next-version", 42));
            assertThat(keys.exactReference(next).capability()).isNotEqualTo(exact.capability());
            assertThat(exact.toString()).doesNotContain(exact.capability());
        }
    }
}
