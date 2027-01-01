package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

/** Shared physical identity for Dataset media pins and Stage retirement in the same Source group. */
final class MetaObjectCustody {
    private MetaObjectCustody() {}

    static ByteString physical(ExactObjectRevision revision) {
        var digest = Sha256Digests.sha256();
        digest.update("PANGROVA-OBJECT-CUSTODY-V17\0".getBytes(StandardCharsets.US_ASCII));
        digest.update((byte) switch (revision.provider()) {
            case S3 -> 1;
            case OSS -> 2;
            default -> throw new IllegalArgumentException("Unsupported versioned provider");
        });
        digest.update(HexFormat.of().parseHex(revision.scopeSha256()));
        for (var part : java.util.List.of(revision.objectKey(), revision.versionId())) {
            byte[] bytes = part.getBytes(StandardCharsets.UTF_8);
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            digest.update(bytes);
        }
        return ByteString.copyFrom(digest.digest());
    }
}
