package org.pangrova.protocol.storage;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;

import java.util.HexFormat;

/** Canonical exact-version receipt conversion, independent of storage SDKs and catalog persistence. */
public final class ObjectRevisionCodec {
    private ObjectRevisionCodec() {}

    /** Encodes the already validated provider-specific immutable identity. */
    public static ExactObjectRevisionRef encode(ExactObjectRevision receipt) {
        var provider = switch (receipt.provider()) {
            case S3 -> ExactObjectRevisionRef.Provider.PROVIDER_S3;
            case OSS -> ExactObjectRevisionRef.Provider.PROVIDER_OSS;
            default -> throw new IllegalArgumentException("Unsupported exact object provider");
        };
        return ExactObjectRevisionRef.newBuilder().setProvider(provider)
                .setScopeSha256(ByteString.copyFrom(HexFormat.of().parseHex(receipt.scopeSha256())))
                .setObjectKey(receipt.objectKey()).setVersionId(receipt.versionId())
                .setSizeBytes(receipt.sizeBytes()).build();
    }

    /** Rejects absent sizes, unknown providers and incomplete immutable identities. */
    public static ExactObjectRevision decode(ExactObjectRevisionRef receipt) {
        if (!receipt.getUnknownFields().asMap().isEmpty() || receipt.getScopeSha256().size() != 32
                || !receipt.hasSizeBytes() || receipt.getSizeBytes() < 0) {
            throw new IllegalArgumentException("Incomplete exact storage revision");
        }
        var provider = switch (receipt.getProvider()) {
            case PROVIDER_S3 -> StorageType.S3;
            case PROVIDER_OSS -> StorageType.OSS;
            default -> throw new IllegalArgumentException("Unknown exact object provider");
        };
        return new ExactObjectRevision(provider, HexFormat.of().formatHex(receipt.getScopeSha256().toByteArray()),
                receipt.getObjectKey(), receipt.getVersionId(), receipt.getSizeBytes());
    }

    /**
     * Converts a historical S3-only version field only with an already resolved, matching S3 authority.
     * Empty legacy values confer no exact revision and must not be synthesized from current HEAD or ETag.
     */
    public static ExactObjectRevision legacyS3(StorageType resolvedProvider, String scopeSha256, String objectKey,
            String originalVersionId, long sizeBytes) {
        if (resolvedProvider != StorageType.S3) {
            throw new IllegalArgumentException("Legacy S3 version does not identify an object in another provider");
        }
        return new ExactObjectRevision(resolvedProvider, scopeSha256, objectKey, originalVersionId, sizeBytes);
    }
}
