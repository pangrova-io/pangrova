package org.pangrova.protocol.catalog;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/** Exact initial declaration authored by the official SDK before a table gains a write head. */
@Internal
public record PaimonInitialSchema(String fingerprint, String objectUri, String json, String sha256) {
    public static final int MAX_BYTES = 4 * 1024 * 1024;

    public PaimonInitialSchema {
        Objects.requireNonNull(json);
        StorageObjectScope.canonical(URI.create(objectUri).getScheme(), objectUri);
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        if (!Sha256Digests.isSha256Hex(fingerprint) || bytes.length == 0 || bytes.length > MAX_BYTES
                || !Sha256Digests.equalSha256(sha256, Sha256Digests.sha256Hex(bytes))) {
            throw new IllegalArgumentException("Invalid immutable Paimon initial schema");
        }
    }

    public byte[] wire() {
        return json.getBytes(StandardCharsets.UTF_8);
    }

    /** Decode the exact stored SDK declaration and verify its immutable wire digest. */
    public static PaimonInitialSchema restore(String fingerprint, String objectUri, byte[] bytes, String sha256) {
        if (bytes.length == 0 || bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("Paimon initial schema exceeds its byte budget");
        }
        try {
            return new PaimonInitialSchema(fingerprint, objectUri,
                    StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString(), sha256);
        } catch (CharacterCodingException failure) {
            throw new IllegalArgumentException("Invalid Paimon initial SDK schema encoding", failure);
        }
    }
}
