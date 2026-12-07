package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

/**
 * Verifies the original SDK lease inventory before a publication owner reserves its member PUTs.
 * These targets have no version IDs. Only a real, durable provider ACK and independent readback can supply those.
 * This check neither enrolls an issuance nor assumes the original Arrow input can be replayed.
 */
public final class LanceBlobStageEvidence {
    private static final int MAX_MEMBERS = 258;
    private static final int MAX_ROWS = 4096;
    private static final int MAX_WIRE = 300 * 1024;
    private static final long MIB = 1024 * 1024L;
    private final LanceBlobStageInventory inventory;
    private final List<ExactObjectRevision.Target> targets;

    private LanceBlobStageEvidence(LanceBlobStageInventory inventory, List<ExactObjectRevision.Target> targets) {
        this.inventory = inventory;
        this.targets = List.copyOf(targets);
    }

    public LanceBlobStageInventory inventory() {
        return inventory;
    }
    public ExactObjectRevision.Target target(int ordinal) {
        return targets.get(ordinal);
    }

    /** Immutable identity and bounds of the actual Native invocation; never derived from its response. */
    public record Expected(UUID transaction, long timestampNanos, long stageBytes, long metadataBytes) {
        public Expected {
            if (transaction == null || transaction.equals(new UUID(0, 0)) || timestampNanos <= 0
                    || stageBytes <= 0 || stageBytes > 256 * MIB
                    || metadataBytes < 64 * 1024 || metadataBytes > 8 * MIB) {
                throw new IllegalArgumentException("Invalid original managed Blob grant");
            }
        }
    }

    /** Checks the staged inventory against the original publication and its bounds. */
    public static LanceBlobStageEvidence verify(SourcePublicationReservation reservation, Expected expected,
            byte[] originalResponse) {
        if (originalResponse == null || originalResponse.length == 0 || originalResponse.length > MAX_WIRE
                || reservation.base().version() != 0 || reservation.baseSnapshot().isPresent()
                || !Sha256Digests.isSha256Hex(reservation.exactRevisionScopeSha256())) {
            throw new IllegalArgumentException("Managed Blob CREATE requires a bounded exact original candidate");
        }
        LanceBlobStageInventory report;
        try {
            report = LanceBlobStageInventory.parseFrom(originalResponse);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Invalid Native managed Blob inventory", malformed);
        }
        var id = expected.transaction();
        var uuid = ByteBuffer.allocate(16).putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits());
        if (!report.getPublicationIntentSha256().equals(ByteString.copyFrom(
                    HexFormat.of().parseHex(reservation.fingerprint())))
                || !report.getTransactionUuid().equals(ByteString.copyFrom(uuid.array()))
                || report.getTimestampNanos() != expected.timestampNanos()
                || report.getVersion() != 1 || report.getRows() <= 0 || report.getRows() > MAX_ROWS
                || !report.hasBlobFieldId() || report.getBlobFieldId() < 0
                || report.getInventorySha256().size() != 32 || report.getSemanticSchemaSha256().size() != 32
                || !report.getPhysicalSchemaSha256().equals(ByteString.copyFrom(reservation.base().schemaSha256()))
                || report.getMembersCount() < 3 || report.getMembersCount() > MAX_MEMBERS) {
            throw new IllegalArgumentException("Native managed Blob inventory differs from original CREATE");
        }
        return verifyMembers(reservation, expected, report);
    }

    private static LanceBlobStageEvidence verifyMembers(SourcePublicationReservation reservation, Expected expected,
            LanceBlobStageInventory report) {
        String root = reservation.base().datasetUri();
        String scheme = URI.create(root).getScheme();
        StorageType provider = StorageType.valueOf(scheme.toUpperCase(Locale.ROOT));
        var digest = Sha256Digests.sha256();
        digest.update("pangrova.lance.managed-blob.members.v1\0".getBytes(StandardCharsets.UTF_8));
        digest.update(ByteBuffer.allocate(4).putInt(report.getMembersCount()).array());
        var targets = new ArrayList<ExactObjectRevision.Target>(report.getMembersCount());
        long stage = 0;
        long metadata = 0;
        int manifests = 0;
        int transactions = 0;
        int data = 0;
        ByteString prior = ByteString.EMPTY;
        for (var member : report.getMembersList()) {
            var role = member.getRole();
            String path = member.getRelativePath();
            var bytes = member.getRelativePathBytes();
            long size = member.getSizeBytes();
            if (size <= 0 || size > 64 * MIB || member.getSha256().size() != 32
                    || ByteString.unsignedLexicographicalComparator().compare(prior, bytes) >= 0) {
                throw new IllegalArgumentException("Invalid size, hash or original SDK ordinal");
            }
            var uri = StorageObjectScope.object(scheme, root, root + "/" + path);
            var key = URI.create(uri).getRawPath().substring(1);
            targets.add(new ExactObjectRevision.Target(provider, reservation.exactRevisionScopeSha256(), key, size));
            if (!matches(member, reservation, expected)) {
                throw new IllegalArgumentException("Original SDK member role and path differ");
            }
            switch (role) {
                case MANIFEST -> {
                    manifests++;
                    metadata += size;
                }
                case TRANSACTION -> {
                    transactions++;
                    metadata += size;
                }
                case DATA -> {
                    data++;
                    stage += size;
                }
                case MEDIA -> stage += size;
                default -> throw new IllegalArgumentException("Unknown SDK member role");
            }
            digest.update(ByteBuffer.allocate(8).putInt(member.getRoleValue()).putInt(bytes.size()).array());
            digest.update(bytes.asReadOnlyByteBuffer());
            digest.update(ByteBuffer.allocate(8).putLong(size).array());
            digest.update(member.getSha256().asReadOnlyByteBuffer());
            prior = bytes;
        }
        if (manifests != 1 || transactions != 1 || data == 0 || stage > expected.stageBytes()
                || metadata > expected.metadataBytes() || stage + metadata != report.getTotalBytes()
                || !MessageDigest.isEqual(digest.digest(), report.getInventorySha256().toByteArray())) {
            throw new IllegalArgumentException("Incomplete or inconsistent original staged Blob inventory");
        }
        return new LanceBlobStageEvidence(report, targets);
    }

    private static boolean matches(Member member, SourcePublicationReservation reservation, Expected expected) {
        String path = member.getRelativePath();
        return switch (member.getRole()) {
            case MANIFEST -> path.equals(reservation.manifestRelativePath());
            case TRANSACTION -> path.equals("_transactions/0-" + expected.transaction() + ".txn");
            case DATA -> path.startsWith("data/");
            case MEDIA -> path.startsWith("_blobs/");
            default -> false;
        };
    }
}
