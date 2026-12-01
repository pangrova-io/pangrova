package org.pangrova.indexing.api.codec;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ArtifactStorageReceiptDigest;
import org.pangrova.common.file.ExactObjectRevision;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/** One canonical Native index publication transcript for publishing and checking persisted coverage. */
@Internal
public final class NativeIndexManifestDigest {
    private NativeIndexManifestDigest() {}

    /** Immutable publication header fields already admitted by the caller's generation authority. */
    public record Identity(String tenantId, String artifactId, String artifactType, String generation,
            String sourceId, String sourceSnapshot, String executionKind, String dependencySetSha256,
            String emptyPartitionPolicy, String formatId, int formatMajor, int formatMinor,
            String schemaSha256, String writerBuildId) {}

    /** Immutable member projection; this digest does not admit, read or reclaim physical objects. */
    public record Member(String objectId, String opaqueUri, String objectRole, String sourceObjectId,
            int ordinal, String scope, long sizeBytes, long rowCount, String checksumSha256,
            String encryptionKeyRef, String s3VersionId, Optional<ExactObjectRevision> exactRevision) {}

    /** Preserves the established header, member and receipt framing and ordering. */
    public static String compute(Identity identity, List<Member> members) {
        MessageDigest digest = Sha256Digests.sha256();
        update(digest, identity.tenantId());
        update(digest, identity.artifactId());
        update(digest, identity.artifactType());
        update(digest, identity.generation());
        update(digest, identity.sourceId());
        update(digest, identity.sourceSnapshot());
        update(digest, identity.executionKind());
        update(digest, identity.dependencySetSha256());
        update(digest, identity.emptyPartitionPolicy());
        update(digest, identity.formatId());
        update(digest, Integer.toString(identity.formatMajor()));
        update(digest, Integer.toString(identity.formatMinor()));
        update(digest, identity.schemaSha256().toLowerCase(Locale.ROOT));
        update(digest, identity.writerBuildId());
        // The original manifest used Java String order, including non-ASCII identities.
        // Keep that ordering rather than changing the meaning of published digests.
        var sorted = members.stream().sorted(Comparator.comparing(Member::sourceObjectId)
                .thenComparingInt(Member::ordinal).thenComparing(Member::objectId));
        if (members.stream().noneMatch(member -> !member.s3VersionId().isEmpty()
                || member.exactRevision().isPresent())) {
            sorted.forEach(member -> updateMember(digest, member));
        } else {
            var ordered = sorted.toList();
            ordered.forEach(member -> updateMember(digest, member));
            ArtifactStorageReceiptDigest.appendOrdered(digest, ordered.stream().map(member ->
                    new ArtifactStorageReceiptDigest.Member(
                            member.objectId(), member.s3VersionId(), member.exactRevision())).toList());
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void updateMember(MessageDigest digest, Member member) {
        update(digest, member.sourceObjectId());
        update(digest, member.objectRole());
        update(digest, member.objectId());
        update(digest, member.opaqueUri());
        update(digest, member.checksumSha256().toLowerCase(Locale.ROOT));
        update(digest, Long.toString(member.sizeBytes()));
        update(digest, Long.toString(member.rowCount()));
        update(digest, Integer.toString(member.ordinal()));
        update(digest, member.scope());
        update(digest, member.encryptionKeyRef());
    }

    private static void update(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }
}
