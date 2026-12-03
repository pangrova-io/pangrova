package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

/** Sealed canonical SDK request and independent membership of one exact catalog-managed Paimon branch. */
public record PaimonCatalogProposal(UUID tableUuid, String branch, CatalogObjectMembership.Scope scope,
        UUID parentRevision, long parentSnapshot, String fingerprint, String requestDigest,
        byte[] requestWire, String membershipDigest) {
    public static final int MAX_WIRE_BYTES = 4 * 1024 * 1024;
    private static final byte[] DOMAIN = "paimon-2.1.1-catalog-request-v1".getBytes(StandardCharsets.UTF_8);

    public PaimonCatalogProposal {
        Objects.requireNonNull(tableUuid);
        Objects.requireNonNull(parentRevision);
        Objects.requireNonNull(scope);
        if (branch == null || !branch.matches("[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,254}")
                || parentSnapshot < 0 || parentSnapshot == Long.MAX_VALUE || !Sha256Digests.isSha256Hex(fingerprint)
                || !Sha256Digests.isSha256Hex(membershipDigest)
                || requestWire.length == 0 || requestWire.length > MAX_WIRE_BYTES) {
            throw new IllegalArgumentException("Invalid immutable Paimon catalog proposal");
        }
        requestWire = requestWire.clone();
        if (!Sha256Digests.isSha256Hex(requestDigest)
                || !MessageDigest.isEqual(newRequestDigest().digest(requestWire),
                        HexFormat.of().parseHex(requestDigest))) {
            throw new IllegalArgumentException("Paimon request bytes differ from the prepared wire digest");
        }
    }

    /** Initializes the sole current SDK request commitment for both streaming and retained exact bytes. */
    public static MessageDigest newRequestDigest() {
        var digest = Sha256Digests.sha256();
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(DOMAIN.length).array());
        digest.update(DOMAIN);
        return digest;
    }

    @Override public byte[] requestWire() { return requestWire.clone(); }

    @Override public boolean equals(Object other) {
        if (this == other) return true;
        if (!(other instanceof PaimonCatalogProposal that)) return false;
        return tableUuid.equals(that.tableUuid) && branch.equals(that.branch) && scope.equals(that.scope)
                && parentRevision.equals(that.parentRevision) && parentSnapshot == that.parentSnapshot
                && Sha256Digests.equalSha256(fingerprint, that.fingerprint)
                && Sha256Digests.equalSha256(requestDigest, that.requestDigest)
                && Arrays.equals(requestWire, that.requestWire)
                && Sha256Digests.equalSha256(membershipDigest, that.membershipDigest);
    }

    @Override public int hashCode() {
        return Objects.hash(tableUuid, branch, scope, parentRevision, parentSnapshot, fingerprint, requestDigest,
                Arrays.hashCode(requestWire), membershipDigest);
    }
}
