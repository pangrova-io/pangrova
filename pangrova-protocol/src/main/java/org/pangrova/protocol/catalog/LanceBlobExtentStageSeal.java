package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.common.file.ExactObjectRevision;
import java.util.Objects;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceBlobExtentFinalizeInput;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

/** Canonical two-phase P2 inventory framing. Neither phase grants provider access or publication. */
public final class LanceBlobExtentStageSeal {
    private static final int MAX_WIRE = 300 * 1024;
    private static final int INITIAL_HEADROOM = 4096;
    private static final int MAX_PREFIX = 258;
    private static final int MAX_DELTA_ROWS = 4096;
    private static final long MAX_TOTAL_ROWS = 1L << 32;
    private static final long PACK_RESERVATION = 1024 * 1024;
    private static final long MAX_OBJECT = 64 * 1024 * 1024;
    private static final int PROFILE = LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK_VALUE;
    private static final HexFormat HEX = HexFormat.of();

    private LanceBlobExtentStageSeal() {}

    /** Exactly one original CREATE reservation or independently established retained APPEND parent. */
    public sealed interface Origin permits Genesis, PriorExtent {
        ByteString stableScope();
        long version();
        long rows();
        long objects();
        long bytes();
        ByteString packSha256();
        boolean binds(SourcePublicationReservation reservation);
    }

    /** A genuine version-zero original CREATE reservation, never an accepted snapshot. */
    public record Genesis(CatalogExecutionBinding catalog,
            org.pangrova.protocol.v2.SourcePublicationReservation reservation,
            String datasetUri, ByteString physicalSchema) implements Origin {
        public Genesis {
            LanceBlobExtentProfile.requireGenesisFields(catalog, reservation, datasetUri, physicalSchema);
        }
        @Override public ByteString stableScope() {
            return ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(this));
        }
        @Override public long version() { return 0; }
        @Override public long rows() { return 0; }
        @Override public long objects() { return 0; }
        @Override public long bytes() { return 0; }
        @Override public ByteString packSha256() { return ByteString.EMPTY; }
        @Override public boolean binds(SourcePublicationReservation owner) {
            return datasetUri.equals(owner.base().datasetUri())
                    && physicalSchema.equals(ByteString.copyFrom(owner.base().schemaSha256()))
                    && reservation.equals(LanceBlobExtentProfile.createReservation(owner));
        }
    }

    /** Original independently established retained extent totals, not inferred from a caller's new root. */
    public record PriorExtent(String membershipId, ByteString stableScope, long version, long rows, int field,
            ByteString semanticSchema, long objects, long bytes, ByteString packSha256) implements Origin {
        public PriorExtent {
            if (!Sha256Digests.isSha256Hex(membershipId) || stableScope == null || stableScope.size() != 32
                    || version <= 0 || rows <= 0 || field < 0 || semanticSchema == null || semanticSchema.size() != 32
                    || objects <= 0 || bytes <= 0 || packSha256 == null
                    || (!packSha256.isEmpty() && packSha256.size() != 32)) {
                throw new IllegalArgumentException("Invalid prior exact Blob extent");
            }
        }

        @Override public boolean binds(SourcePublicationReservation reservation) {
            if (reservation.baseSnapshot().isEmpty()) return false;
            var parent = reservation.baseSnapshot().orElseThrow();
            return membershipId.equals(parent.membershipId()) && version == parent.version()
                    && rows == reservation.base().rows() && stableScope.equals(ByteString.copyFrom(
                            LanceBlobExtentProfile.sourceScope(parent)));
        }
    }

    /** The canonical immutable P2 inventory. Only the runtime encoder needs the wire representation. */
    public static final class Inventory {
        private final LanceBlobStageInventory wire;

        Inventory(LanceBlobStageInventory wire) { this.wire = Objects.requireNonNull(wire); }

        public LanceBlobStageInventory wire() { return wire; }
        public byte[] encoded() { return wire.toByteArray(); }
        public boolean terminal() { return wire.hasProducerExtentRoot(); }
        public long rows() { return wire.getRows(); }
        public long version() { return wire.getVersion(); }
        public int memberCount() { return wire.getMembersCount(); }
        public LanceBlobStageEvidence.MemberSummary member(int ordinal) {
            return LanceBlobStageEvidence.MemberSummary.of(wire.getMembers(ordinal));
        }
        public List<LanceBlobStageEvidence.MemberSummary> members() {
            return wire.getMembersList().stream().map(LanceBlobStageEvidence.MemberSummary::of).toList();
        }

        /** Same original member target derivation. Provider version still requires the durable ACK. */
        public ExactObjectRevision.Target target(SourcePublicationReservation reservation, int ordinal) {
            return LanceBlobStageMemberCodec.target(reservation.base().datasetUri(),
                    reservation.exactRevisionScopeSha256(), wire.getMembers(ordinal));
        }

        /** Validate the original extent root against the actual current publication. */
        public ExtentRootSummary requireRoot(AcceptedSourceSnapshot candidate, boolean genesis) {
            var root = wire.getProducerExtentRoot();
            LanceBlobExtentProfile.requireRoot(root, candidate);
            if (genesis && (root.getVersion() != 1 || !root.getParentPackSha256().isEmpty())) {
                throw new IllegalArgumentException("Original extent CREATE cannot inherit a pack");
            }
            return new ExtentRootSummary(root.getDataObjects(), root.getDataBytes(),
                    HEX.formatHex(root.getPackSha256().toByteArray()));
        }

        @Override public boolean equals(Object other) {
            return other instanceof Inventory inventory && wire.equals(inventory.wire);
        }
        @Override public int hashCode() { return wire.hashCode(); }
    }

    /** Exact original root totals and physical pack checksum, not an independent grant. */
    public record ExtentRootSummary(long dataObjects, long dataBytes, String packDigest) {}

    /** Use the one original stored inventory verifier, then expose its canonical semantic view. */
    public static Inventory storedView(byte[] raw) { return new Inventory(storedInventory(raw)); }

    /** Use the original terminal verifier, without re-decoding or predicting provider identity. */
    public static Inventory finalView(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected, Initial initial, Origin origin,
            List<CatalogObjectMembership.ExactReceipt> verified, byte[] finalRaw) {
        return new Inventory(finalInventory(reservation, expected, initial, origin, verified, finalRaw));
    }

    /** The frozen original prefix and its exact canonical raw identity. */
    public static final class Initial {
        private final LanceBlobStageInventory inventory;
        private final ByteString rawSha256;
        private final Origin origin;
        private final long dataObjects;
        private final long dataBytes;
        private final long metadataBytes;

        private Initial(LanceBlobStageInventory inventory, ByteString rawSha256, Origin origin,
                long dataObjects, long dataBytes, long metadataBytes) {
            this.inventory = inventory;
            this.rawSha256 = rawSha256;
            this.origin = origin;
            this.dataObjects = dataObjects;
            this.dataBytes = dataBytes;
            this.metadataBytes = metadataBytes;
        }

        public LanceBlobStageInventory inventory() { return inventory; }
        public Inventory view() { return new Inventory(inventory); }
        public ByteString rawSha256() { return rawSha256; }
        public long dataObjects() { return dataObjects; }
        public long dataBytes() { return dataBytes; }
        public long metadataBytes() { return metadataBytes; }
    }

    /** Validate initial output without inventing any provider revision or future pack identity. */
    public static Initial initial(SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected expected,
            Origin origin, byte[] raw) {
        var value = parse(raw);
        if (origin == null || !origin.binds(reservation) || raw.length > MAX_WIRE - INITIAL_HEADROOM
                || !initialShape(value)
                || !initialIdentity(reservation, expected, value)
                || (origin instanceof PriorExtent prior && (value.getBlobFieldIds(0) != prior.field()
                        || !value.getSemanticSchemaSha256().equals(prior.semanticSchema())))) {
            throw invalid();
        }
        return verifyPrefix(reservation, expected, value, origin, raw);
    }

    private static boolean initialShape(LanceBlobStageInventory value) {
        return value.getClosureProfileValue() == PROFILE
                && !value.hasProducerExtentRoot() && value.getOriginalInitialInventorySha256().isEmpty()
                && value.getVerifiedPrefixReceiptsSha256().isEmpty()
                && !value.hasProducerSegmentSeal() && !value.hasProducerTreeSeal()
                && value.getSemanticSchemaSha256().size() == 32
                && value.getProducerExtentRowRootSha256().size() == 32
                && value.getBlobFieldIdsCount() == 1 && value.getBlobFieldIds(0) >= 0
                && value.getMembersCount() >= 3 && value.getMembersCount() <= MAX_PREFIX;
    }

    private static boolean initialIdentity(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected, LanceBlobStageInventory value) {
        var tx = ByteBuffer.allocate(16).putLong(expected.transaction().getMostSignificantBits())
                .putLong(expected.transaction().getLeastSignificantBits()).array();
        return reservation.receiptProtocol() == SourcePublicationReservation.WINNER_CHECKSUM_V3
                && Sha256Digests.isSha256Hex(reservation.exactRevisionScopeSha256())
                && reservation.baseSnapshot().map(parent -> parent.exactRevisionScopeSha256()
                        .equals(reservation.exactRevisionScopeSha256())).orElse(reservation.base().version() == 0)
                && value.getPublicationIntentSha256().equals(
                        ByteString.copyFrom(HEX.parseHex(reservation.fingerprint())))
                && value.getTransactionUuid().equals(ByteString.copyFrom(tx))
                && value.getTimestampNanos() == expected.timestampNanos()
                && value.getVersion() == Math.addExact(reservation.base().version(), 1)
                && value.getRows() > reservation.base().rows()
                && value.getRows() - reservation.base().rows() <= MAX_DELTA_ROWS
                && value.getRows() <= MAX_TOTAL_ROWS
                && value.getPhysicalSchemaSha256().equals(ByteString.copyFrom(reservation.base().schemaSha256()));
    }

    private static Initial verifyPrefix(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected, LanceBlobStageInventory value, Origin origin, byte[] raw) {
        long dataBytes = 0;
        long dataObjects = 0;
        long metadata = 0;
        int manifests = 0;
        int transactions = 0;
        int data = 0;
        ByteString previous = ByteString.EMPTY;
        for (var member : value.getMembersList()) {
            if (!member.getUnknownFields().asMap().isEmpty() || member.getSizeBytes() <= 0
                    || member.getSizeBytes() > MAX_OBJECT || member.getSha256().size() != 32
                    || ByteString.unsignedLexicographicalComparator()
                            .compare(previous, member.getRelativePathBytes()) >= 0) {
                throw invalid();
            }
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.requireRelativePath(member.getRelativePath());
            switch (member.getRole()) {
                case MANIFEST -> {
                    if (!member.getRelativePath().equals(reservation.manifestRelativePath())) throw invalid();
                    manifests++;
                    metadata = Math.addExact(metadata, member.getSizeBytes());
                }
                case TRANSACTION -> {
                    if (!member.getRelativePath().equals("_transactions/" + reservation.base().version()
                            + "-" + expected.transaction() + ".txn")) {
                        throw invalid();
                    }
                    transactions++;
                    metadata = Math.addExact(metadata, member.getSizeBytes());
                }
                case DATA, MEDIA -> {
                    boolean physicalData = member.getRole() == Member.Role.DATA;
                    if (!member.getRelativePath().startsWith(physicalData ? "data/" : "_blobs/")) throw invalid();
                    if (physicalData) data++;
                    dataObjects++;
                    dataBytes = Math.addExact(dataBytes, member.getSizeBytes());
                }
                default -> throw invalid();
            }
            previous = member.getRelativePathBytes();
        }
        if (manifests != 1 || transactions != 1 || data == 0 || dataObjects > 256
                || dataBytes > expected.stageBytes()
                || Math.addExact(metadata, PACK_RESERVATION) > expected.metadataBytes()
                || Math.addExact(dataBytes, metadata) != value.getTotalBytes()
                || !memberDigest(value.getMembersList(), false).equals(value.getInventorySha256())) {
            throw invalid();
        }
        return new Initial(value, digest(raw), origin, dataObjects, dataBytes, metadata);
    }

    /** Freeze the canonical receipt request from the already VERIFIED original owner rows, in ordinal order. */
    public static LanceBlobExtentFinalizeInput request(SourcePublicationReservation reservation, Initial initial,
            List<CatalogObjectMembership.ExactReceipt> verified) {
        var scope = new CatalogObjectMembership.Scope(reservation.exactRevisionScopeSha256(),
                reservation.base().datasetUri());
        if (!initial.origin.binds(reservation) || !initial.inventory().getPublicationIntentSha256().equals(
                ByteString.copyFrom(HEX.parseHex(reservation.fingerprint())))
                || verified.size() != initial.inventory().getMembersCount()) throw invalid();
        var result = LanceBlobExtentFinalizeInput.newBuilder().setInitialInventorySha256(initial.rawSha256());
        for (int ordinal = 0; ordinal < verified.size(); ordinal++) {
            var exact = verified.get(ordinal);
            var member = initial.inventory().getMembers(ordinal);
            var receipt = exact.toMembershipReceipt(scope);
            if (!exact.uri().equals(scope.tableRoot() + "/" + member.getRelativePath())
                    || receipt.bytes() != member.getSizeBytes()
                    || !receipt.sha256().equals(HEX.formatHex(member.getSha256().toByteArray()))) {
                throw invalid();
            }
            result.addVerifiedPrefix(NativeDatasetReadReceiptCodec.encodeObject(scope.tableRoot(), exact));
        }
        var canonical = result.build();
        if (canonical.getSerializedSize() > 1024 * 1024) throw invalid();
        return canonical;
    }

    /**
     * Decode an already fenced and durably stored P2 stage for the existing member
     * reservation operations. This is not the independent final or accepted proof.
     */
    public static LanceBlobStageInventory storedInventory(byte[] raw) {
        var value = parse(raw);
        if (value.getClosureProfileValue() != PROFILE || value.getMembersCount() < 3
                || value.getMembersCount() > MAX_PREFIX + 1) throw invalid();
        boolean terminal = value.hasProducerExtentRoot();
        long packs = value.getMembersList().stream()
                .filter(member -> member.getRole() == Member.Role.EXTENT_PACK).count();
        if (terminal ? packs != 1 || value.getMembers(value.getMembersCount() - 1).getRole() != Member.Role.EXTENT_PACK
                || value.getOriginalInitialInventorySha256().size() != 32
                || value.getVerifiedPrefixReceiptsSha256().size() != 32
                : packs != 0 || !value.getOriginalInitialInventorySha256().isEmpty()
                        || !value.getVerifiedPrefixReceiptsSha256().isEmpty()) {
            throw invalid();
        }
        if (!memberDigest(value.getMembersList(), terminal).equals(value.getInventorySha256())) throw invalid();
        return value;
    }

    /** Recover the exact original initial phase from a persisted terminal envelope, without another provider call. */
    public static Initial recoverInitial(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected, Origin origin, byte[] finalRaw) {
        return initial(reservation, expected, origin, exactInitialPrefix(parse(finalRaw)).toByteArray());
    }

    /** Reconstruct the exact original raw prefix for both durable recovery and independent observer framing. */
    static LanceBlobStageInventory exactInitialPrefix(LanceBlobStageInventory value) {
        if (value.getClosureProfileValue() != PROFILE || !value.hasProducerExtentRoot()
                || value.getOriginalInitialInventorySha256().size() != 32
                || value.getVerifiedPrefixReceiptsSha256().size() != 32
                || value.getMembersCount() < 4 || value.getMembersCount() > MAX_PREFIX + 1) throw invalid();
        int ordinal = value.getMembersCount() - 1;
        var pack = value.getMembers(ordinal);
        if (pack.getRole() != Member.Role.EXTENT_PACK || pack.getSizeBytes() <= 0
                || pack.getSizeBytes() > PACK_RESERVATION || value.getTotalBytes() <= pack.getSizeBytes()) {
            throw invalid();
        }
        var prefix = value.toBuilder().removeMembers(ordinal).clearProducerExtentRoot()
                .clearOriginalInitialInventorySha256().clearVerifiedPrefixReceiptsSha256()
                .setTotalBytes(Math.subtractExact(value.getTotalBytes(), pack.getSizeBytes()));
        prefix.setInventorySha256(memberDigest(prefix.getMembersList(), false));
        var result = prefix.build();
        if (!digest(result.toByteArray()).equals(value.getOriginalInitialInventorySha256())) throw invalid();
        return result;
    }

    /** Structural request check at the original Worker boundary, before acquiring a stage or doing I/O. */
    public static void requireFinalizeInput(LanceBlobStageControlRequest stage) {
        if (!stage.hasExtentFinalize() || stage.getClosureProfileValue() != PROFILE) throw invalid();
        var input = stage.getExtentFinalize();
        receiptDigest(input);
        var scope = new CatalogObjectMembership.Scope(HEX.formatHex(
                stage.getExactRevisionScopeSha256().toByteArray()), stage.getDatasetUri());
        ByteString previous = ByteString.EMPTY;
        for (var receipt : input.getVerifiedPrefixList()) {
            var exact = NativeDatasetReadReceiptCodec.decodeObject(scope.tableRoot(), receipt);
            exact.toMembershipReceipt(scope);
            if (!NativeDatasetReadReceiptCodec.encodeObject(scope.tableRoot(), exact).equals(receipt)
                    || exact.revision().sizeBytes() <= 0 || exact.revision().sizeBytes() > MAX_OBJECT
                    || ByteString.unsignedLexicographicalComparator()
                            .compare(previous, receipt.getRelativePathBytes()) >= 0) {
                throw invalid();
            }
            previous = receipt.getRelativePathBytes();
        }
    }

    /** Exact raw canonical receipt request digest; length framing is shared with the Native producer. */
    public static ByteString receiptDigest(LanceBlobExtentFinalizeInput request) {
        if (!request.getUnknownFields().asMap().isEmpty() || request.getInitialInventorySha256().size() != 32
                || request.getVerifiedPrefixCount() < 3 || request.getVerifiedPrefixCount() > MAX_PREFIX
                || request.getSerializedSize() > 1024 * 1024) throw invalid();
        var proof = Sha256Digests.sha256();
        proof.update("pangrova.lance.managed-blob.verified-prefix.v1\0".getBytes(StandardCharsets.UTF_8));
        proof.update(request.getInitialInventorySha256().asReadOnlyByteBuffer());
        proof.update(ByteBuffer.allocate(4).putInt(request.getVerifiedPrefixCount()).array());
        for (var receipt : request.getVerifiedPrefixList()) {
            byte[] encoded = receipt.toByteArray();
            proof.update(ByteBuffer.allocate(4).putInt(encoded.length).array());
            proof.update(encoded);
        }
        return ByteString.copyFrom(proof.digest());
    }

    /** Verify the exact one-time terminal pack addition; every earlier receipt and ordinal is unchanged. */
    public static LanceBlobStageInventory finalInventory(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected, Initial initial, Origin origin,
            List<CatalogObjectMembership.ExactReceipt> verified, byte[] finalRaw) {
        var finalValue = parse(finalRaw);
        var preceding = initial.inventory();
        var rebound = initial(reservation, expected, origin, preceding.toByteArray());
        if (!initial.origin.equals(origin) || !initial.rawSha256().equals(rebound.rawSha256())
                || finalValue.getMembersCount() != preceding.getMembersCount() + 1
                || !finalValue.hasProducerExtentRoot()) throw invalid();
        var pack = finalValue.getMembers(finalValue.getMembersCount() - 1);
        var root = finalValue.getProducerExtentRoot();
        if (origin instanceof Genesis genesis) {
            LanceBlobExtentProfile.requireGenesisRoot(root, genesis);
        } else {
            LanceBlobExtentProfile.requireSuccessorRoot(root, reservation.baseSnapshot().orElseThrow(),
                    reservation.fingerprint());
        }
        if (pack.getRole() != Member.Role.EXTENT_PACK || !pack.getUnknownFields().asMap().isEmpty()
                || !pack.getRelativePath().equals("_pangrova/blob-extents/" + reservation.fingerprint()
                        + "/" + HEX.formatHex(root.getPackSha256().toByteArray()) + ".bin")
                || pack.getSizeBytes() != root.getPackBytes() || !pack.getSha256().equals(root.getPackSha256())
                || root.getRows() != preceding.getRows() || root.getBlobFieldId() != preceding.getBlobFieldIds(0)
                || !root.getRowRootSha256().equals(preceding.getProducerExtentRowRootSha256())
                || !root.getParentPackSha256().equals(origin.packSha256())
                || root.getDataObjects() != Math.addExact(origin.objects(), initial.dataObjects())
                || root.getDataBytes() != Math.addExact(origin.bytes(), initial.dataBytes())
                || Math.addExact(initial.metadataBytes(), pack.getSizeBytes()) > expected.metadataBytes()) {
            throw invalid();
        }
        var exactRequest = request(reservation, initial, verified);
        var rebuilt = preceding.toBuilder().addMembers(pack).setProducerExtentRoot(root)
                .setOriginalInitialInventorySha256(initial.rawSha256())
                .setVerifiedPrefixReceiptsSha256(receiptDigest(exactRequest))
                .setTotalBytes(Math.addExact(preceding.getTotalBytes(), pack.getSizeBytes()));
        rebuilt.setInventorySha256(memberDigest(rebuilt.getMembersList(), true));
        if (!rebuilt.build().equals(finalValue)) throw invalid();
        return finalValue;
    }

    static ByteString memberDigest(List<Member> members, boolean terminal) {
        MessageDigest proof = Sha256Digests.sha256();
        proof.update((terminal ? "pangrova.lance.managed-blob.members.v2\0"
                : "pangrova.lance.managed-blob.members.v1\0").getBytes(StandardCharsets.UTF_8));
        proof.update(ByteBuffer.allocate(4).putInt(members.size()).array());
        for (var member : members) {
            var path = member.getRelativePathBytes();
            proof.update(ByteBuffer.allocate(8).putInt(member.getRoleValue()).putInt(path.size()).array());
            proof.update(path.asReadOnlyByteBuffer());
            proof.update(ByteBuffer.allocate(8).putLong(member.getSizeBytes()).array());
            proof.update(member.getSha256().asReadOnlyByteBuffer());
        }
        return ByteString.copyFrom(proof.digest());
    }

    private static LanceBlobStageInventory parse(byte[] raw) {
        if (raw == null || raw.length == 0 || raw.length > MAX_WIRE) throw invalid();
        try {
            var value = LanceBlobStageInventory.parseFrom(raw);
            if (!value.getUnknownFields().asMap().isEmpty() || !Arrays.equals(raw, value.toByteArray())) {
                throw invalid();
            }
            return value;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original Blob extent inventory", malformed);
        }
    }

    private static ByteString digest(byte[] raw) {
        return ByteString.copyFrom(Sha256Digests.sha256().digest(raw));
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException(
                "Original Blob extent differs from its frozen prefix or exact verified receipts");
    }
}
