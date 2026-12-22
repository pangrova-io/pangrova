package org.pangrova.protocol.catalog;

import java.util.HexFormat;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceWinnerReceipt;
import org.pangrova.protocol.source.SourceWinnerWireShape;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceTransactionReference;
import org.pangrova.protocol.v2.PreparedSourceObject;
import org.pangrova.protocol.v2.SourceObjectPurpose;

/**
 * Private original typed winner wire fact. Encoding and verifying the same
 * receipt does not prove an actual joined task, authorize publication, or
 * admit a provider to the existing S3 preparation and cleanup path.
 */
@Internal
public final class SourceWinnerWireReceipt {
    private SourceWinnerWireReceipt() { }

    /** Attach the actual original typed OSS version to the pre-existing winner header. */
    public static LanceTransactionReference encodeOriginal(LanceTransactionReference header,
            SourceWinnerReceipt receipt, String datasetUri, String scope) {
        SourceWinnerWireShape.requireLegacy(header);
        requireOriginalFields(header, receipt, datasetUri, scope);
        return header.toBuilder().setExactRevision(ObjectRevisionCodec.encode(receipt.revision())).build();
    }

    /** Encode the same original version in the prepared inventory, without a legacy S3 token. */
    public static PreparedSourceObject encodePrepared(SourceWinnerReceipt receipt, String datasetUri, String scope) {
        requireOss(receipt, datasetUri, scope);
        return PreparedSourceObject.newBuilder().setRelativePath(receipt.relativePath())
                .setSizeBytes(receipt.revision().sizeBytes())
                .setPurpose(SourceObjectPurpose.SOURCE_OBJECT_PURPOSE_WINNER_SIDECAR)
                .setExactRevision(ObjectRevisionCodec.encode(receipt.revision())).build();
    }

    /** Match an original winner and its typed inventory data; no candidate or publication is made visible. */
    public static SourceWinnerReceipt decodePair(LanceTransactionReference original, PreparedSourceObject prepared,
            String datasetUri, String scope) {
        if (!original.hasExactRevision() || !prepared.hasExactRevision() || !prepared.getS3VersionId().isEmpty()
                || !prepared.getUnknownFields().asMap().isEmpty()
                || prepared.getPurpose() != SourceObjectPurpose.SOURCE_OBJECT_PURPOSE_WINNER_SIDECAR) {
            throw new IllegalArgumentException("Incomplete private typed winner inventory");
        }
        var receipt = new SourceWinnerReceipt(original.getRelativeObjectKey(),
                ObjectRevisionCodec.decode(original.getExactRevision()), checksum(original));
        requireOriginalFields(original, receipt, datasetUri, scope);
        if (!receipt.revision().equals(ObjectRevisionCodec.decode(prepared.getExactRevision()))
                || !receipt.relativePath().equals(prepared.getRelativePath())
                || receipt.revision().sizeBytes() != prepared.getSizeBytes()) {
            throw new IllegalArgumentException("Typed source inventory differs from its original acknowledged winner");
        }
        return receipt;
    }

    private static void requireOriginalFields(LanceTransactionReference original, SourceWinnerReceipt receipt,
            String datasetUri, String scope) {
        requireOss(receipt, datasetUri, scope);
        if (!original.getUnknownFields().asMap().isEmpty() || !original.getS3VersionId().isEmpty()
                || !receipt.relativePath().equals(original.getRelativeObjectKey())
                || receipt.revision().sizeBytes() != original.getSizeBytes()
                || !receipt.contentSha256().equals(checksum(original))) {
            throw new IllegalArgumentException("Typed source winner differs from its original byte evidence");
        }
    }

    private static String checksum(LanceTransactionReference original) {
        var checksum = original.getSha256();
        if (!original.hasSha256() || !checksum.getUnknownFields().asMap().isEmpty()
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != 32) {
            throw new IllegalArgumentException("Typed source winner requires its original byte SHA-256");
        }
        return HexFormat.of().formatHex(checksum.getDigest().toByteArray());
    }

    private static void requireOss(SourceWinnerReceipt receipt, String datasetUri, String scope) {
        if (receipt.revision().provider() != StorageType.OSS) {
            throw new IllegalArgumentException("Existing S3 winners retain their original legacy wire projection");
        }
        receipt.requireOriginal(datasetUri, scope);
    }
}
