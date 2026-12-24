package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Verifies the original SDK lease inventory before a publication owner reserves its member PUTs.
 * These targets have no version IDs. Only a real, durable provider ACK and independent readback can supply those.
 * This check neither enrolls an issuance nor assumes the original Arrow input can be replayed.
 */
public final class LanceBlobStageEvidence {
    private static final int MAX_MEMBERS = 259;
    private static final int MAX_DATA_MEMBERS = 256;
    private static final int MAX_ROWS = 4096;
    private static final int MAX_WIRE = 300 * 1024;
    private static final long MIB = 1024 * 1024L;
    private final LanceBlobStageInventory inventory;
    private final List<ExactObjectRevision.Target> targets;
    private final CatalogObjectMembership.Scope scope;

    private LanceBlobStageEvidence(LanceBlobStageInventory inventory, List<ExactObjectRevision.Target> targets,
            CatalogObjectMembership.Scope scope) {
        this.inventory = inventory;
        this.targets = List.copyOf(targets);
        this.scope = scope;
    }

    public LanceBlobStageInventory inventory() {
        return inventory;
    }
    /**
     * Exact durable parent header evidence, after the original store independently joined its producer
     * and observer. The wire payload is private; this does not grant access or advance visibility.
     */
    public static final class StoredParentEvidence {
        private static final int MAX_OBSERVATION_BYTES = 1024;
        private static final int EXTENT_WIRE = LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK_VALUE;
        private final AcceptedSourceSnapshot reference;
        private final LanceBlobStageInventory inventory;
        private final LanceBlobCandidateObserveResult observation;

        private StoredParentEvidence(AcceptedSourceSnapshot reference, LanceBlobStageInventory inventory,
                LanceBlobCandidateObserveResult observation) {
            this.reference = reference;
            this.inventory = inventory;
            this.observation = observation;
        }

        /** Validate the canonical retained producer and original independently drained observer. */
        public static StoredParentEvidence decode(AcceptedSourceSnapshot reference, byte[] rawInventory,
                byte[] rawObservation, int memberCount, long rows, byte[] selectionSha256, String observerId,
                byte[] observerRequest) {
            try {
                if (rawInventory == null || rawInventory.length == 0 || rawInventory.length > MAX_WIRE
                        || rawObservation == null || rawObservation.length == 0
                        || rawObservation.length > MAX_OBSERVATION_BYTES) throw invalidParent();
                var inventory = LanceBlobStageInventory.parseFrom(rawInventory);
                var observation = LanceBlobCandidateObserveResult.parseFrom(rawObservation);
                if (!Arrays.equals(rawInventory, inventory.toByteArray())
                        || !inventory.getUnknownFields().asMap().isEmpty()
                        || inventory.getMembersCount() != memberCount || inventory.getBlobFieldIdsCount() != 1
                        || inventory.getBlobFieldIds(0) < 0 || inventory.getVersion() != reference.version()
                        || inventory.getRows() != rows || !inventory.getPublicationIntentSha256().equals(
                                ByteString.copyFrom(HexFormat.of().parseHex(reference.membershipId())))
                        || !inventory.getPhysicalSchemaSha256().equals(ByteString.copyFrom(reference.schemaSha256()))
                        || inventory.getSemanticSchemaSha256().size() != 32
                        || inventory.getInventorySha256().size() != 32) {
                    throw invalidParent();
                }
                if (!Arrays.equals(rawObservation, observation.toByteArray())
                        || !observation.getUnknownFields().asMap().isEmpty() || !observation.getSdkJoined()
                        || !observation.getInventorySha256().equals(inventory.getInventorySha256())
                        || !observation.getPhysicalSchemaSha256().equals(inventory.getPhysicalSchemaSha256())
                        || !observation.getSemanticSchemaSha256().equals(inventory.getSemanticSchemaSha256())
                        || observation.getRows() != inventory.getRows() || observation.getFieldRowsCount() != 1
                        || !observation.getFieldRows(0).getUnknownFields().asMap().isEmpty()
                        || !observation.getFieldRows(0).hasFieldId()
                        || observation.getFieldRows(0).getFieldId() != inventory.getBlobFieldIds(0)
                        || observation.getSelectionSha256().size() != 32
                        || !observation.getSelectionSha256().equals(ByteString.copyFrom(selectionSha256))
                        || !observation.hasOriginalObserver()
                        || !observation.getOriginalObserver().getInvocationId().equals(observerId)
                        || !observation.getOriginalObserver().getRequestSha256().equals(
                                ByteString.copyFrom(observerRequest))) {
                    throw invalidParent();
                }
                return new StoredParentEvidence(reference, inventory, observation);
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Malformed original accepted Blob extent evidence", malformed);
            }
        }

        public ByteString semanticSchema() { return inventory.getSemanticSchemaSha256(); }

        /** The original accepted P2 root and its independently retained physical pack. */
        public record AcceptedExtent(AcceptedSourceClosure closure, LanceBlobExtentStageSeal.PriorExtent prior) {}

        /** Preserve the original stored P2 inventory and candidate observation seal checks. */
        public AcceptedExtent extent(ExactReceipt manifest, ExactReceipt pack,
                long dataObjects, Long dataBytes, String sealedSha256) {
            var observed = observation.getFieldRows(0);
            if (dataBytes == null || pack == null || inventory.getClosureProfileValue() != EXTENT_WIRE
                    || !inventory.hasProducerExtentRoot() || observation.getClosureProfileValue() != EXTENT_WIRE
                    || !observed.hasExtentRoot() || !observed.getRowsSha256().isEmpty()
                    || inventory.hasProducerSegmentSeal() || inventory.hasProducerTreeSeal()
                    || observed.hasSegmentSeal() || observed.hasTreeSeal()
                    || inventory.getOriginalInitialInventorySha256().size() != 32
                    || inventory.getVerifiedPrefixReceiptsSha256().size() != 32
                    || inventory.getProducerExtentRowRootSha256().size() != 32
                    || inventory.getMembersCount() < 4 || inventory.getMembersCount() > MAX_MEMBERS) {
                throw invalidParent();
            }
            LanceBlobExtentStageSeal.storedInventory(inventory.toByteArray());
            var root = inventory.getProducerExtentRoot();
            var packMember = inventory.getMembers(inventory.getMembersCount() - 1);
            if (packMember.getRole() != Member.Role.EXTENT_PACK || !packMember.getUnknownFields().asMap().isEmpty()
                    || !packMember.getSha256().equals(root.getPackSha256())
                    || !pack.uri().equals(reference.datasetUri() + "/" + packMember.getRelativePath())
                    || packMember.getSizeBytes() != root.getPackBytes() || !root.equals(observed.getExtentRoot())
                    || root.getRows() != inventory.getRows() || root.getDataObjects() != dataObjects
                    || root.getDataBytes() != dataBytes || root.getBlobFieldId() != inventory.getBlobFieldIds(0)
                    || !root.getRowRootSha256().equals(inventory.getProducerExtentRowRootSha256())
                    || !Sha256Digests.equalSha256(sealedSha256, pack.sha256())) {
                throw invalidParent();
            }
            return new AcceptedExtent(AcceptedSourceClosure.extentPack(reference, manifest, root, pack),
                    new LanceBlobExtentStageSeal.PriorExtent(reference.membershipId(), root.getSourceScopeSha256(),
                            reference.version(), root.getRows(), root.getBlobFieldId(),
                            inventory.getSemanticSchemaSha256(),
                            root.getDataObjects(), root.getDataBytes(), root.getPackSha256()));
        }

        /** Original bounded V1 parent only, before migration to the P2 extent format. */
        public AcceptedField requireLegacy(long baseRows, long dataObjects,
                Long dataBytes, ExactReceipt pack) {
            var field = acceptedField(reference, inventory.toByteArray());
            var observed = observation.getFieldRows(0);
            if (dataBytes != null || pack != null || dataObjects <= 0 || dataObjects > LanceBlobAppendParent.MAX_MEMBERS
                    || inventory.getRows() != baseRows || field.rows() != inventory.getRows()
                    || field.id() != inventory.getBlobFieldIds(0) || observation.getClosureProfileValue() != 0
                    || observed.hasExtentRoot() || observed.getRowsSha256().size() != 32
                    || (inventory.hasProducerSegmentSeal()
                            && !inventory.getProducerSegmentSeal().equals(observed.getSegmentSeal()))
                    || (inventory.hasProducerTreeSeal()
                            && !inventory.getProducerTreeSeal().equals(observed.getTreeSeal()))) {
                throw invalidParent();
            }
            return field;
        }

        private static IllegalStateException invalidParent() {
            return new IllegalStateException("Original accepted Blob extent parent evidence is unavailable or differs");
        }
    }

    /** Exact stored member identity; no generated protocol class is needed by the catalog ledger. */
    public record MemberSummary(String role, String relativePath, long sizeBytes, String sha256) {
        private static MemberSummary of(Member member) {
            return new MemberSummary(member.getRole().name(), member.getRelativePath(),
                    member.getSizeBytes(), HexFormat.of().formatHex(member.getSha256().toByteArray()));
        }
    }

    public long rows() { return inventory.getRows(); }

    public int memberCount() { return inventory.getMembersCount(); }

    public MemberSummary member(int ordinal) { return MemberSummary.of(inventory.getMembers(ordinal)); }

    public ExactObjectRevision.Target target(int ordinal) {
        return targets.get(ordinal);
    }

    /**
     * Verified stage receipts, not an accepted source snapshot. Metadata receipts are retained separately:
     * neither the manifest itself nor its transaction is a data member in the read closure.
     */
    public record StageReceipts(ExactReceipt manifest, ExactReceipt transaction, List<ExactReceipt> dataAndMedia,
            CatalogObjectMembership membership, Optional<ExactReceipt> segmentManifest) {
        /** Historical V1 and bounded producer-root-only receipts retain the same original meaning. */
        public StageReceipts(ExactReceipt manifest, ExactReceipt transaction, List<ExactReceipt> dataAndMedia,
                CatalogObjectMembership membership) {
            this(manifest, transaction, dataAndMedia, membership, Optional.empty());
        }

        public StageReceipts {
            Objects.requireNonNull(manifest);
            Objects.requireNonNull(transaction);
            dataAndMedia = List.copyOf(dataAndMedia);
            Objects.requireNonNull(membership);
            Objects.requireNonNull(segmentManifest);
        }
    }

    /**
     * Join the independently read-back, durable owner's ordered receipts with the original sealed SDK inventory.
     * Does not issue a write, infer provider versions, or replace an independent SDK manifest observation.
     */
    public StageReceipts verifyReceipts(Iterator<ExactReceipt> receipts) {
        Objects.requireNonNull(receipts);
        ExactReceipt manifest = null;
        ExactReceipt transaction = null;
        ExactReceipt segmentManifest = null;
        var selected = new ArrayList<Required>();
        var dataAndMedia = new ArrayList<ExactReceipt>();
        // Consume each receipt once, in the original SDK ordinal order. The sealed inventory is bounded.
        for (int ordinal = 0; ordinal < targets.size(); ordinal++) {
            if (!receipts.hasNext()) {
                throw new IllegalArgumentException("Missing durable staged member receipt");
            }
            var receipt = receipts.next();
            var member = inventory.getMembers(ordinal);
            var target = targets.get(ordinal);
            String uri = scope.tableRoot() + "/" + member.getRelativePath();
            if (!uri.equals(receipt.uri()) || !target.acknowledged(receipt.revision().versionId())
                    .equals(receipt.revision()) || !Sha256Digests.equalSha256(
                        HexFormat.of().formatHex(member.getSha256().toByteArray()), receipt.sha256())) {
                throw new IllegalArgumentException("Durable receipt differs from the original staged member");
            }
            switch (member.getRole()) {
                case MANIFEST -> {
                    manifest = receipt;
                }
                case TRANSACTION -> {
                    transaction = receipt;
                }
                case SEGMENT_MANIFEST -> {
                    if (segmentManifest != null) throw new IllegalArgumentException("Duplicate segment manifest");
                    segmentManifest = receipt;
                }
                case DATA, MEDIA -> {
                    selected.add(new Required(uri, target.sizeBytes()));
                    dataAndMedia.add(receipt);
                }
                default -> throw new IllegalStateException("Unverified staged member role");
            }
        }
        if (receipts.hasNext()) {
            throw new IllegalArgumentException("Unexpected durable staged member receipt");
        }
        var membership = CatalogObjectMembership.verifyExact(scope, selected.iterator(), dataAndMedia.iterator());
        return new StageReceipts(manifest, transaction, dataAndMedia, membership,
                Optional.ofNullable(segmentManifest));
    }

    /** Original versioned inputs to an independent SDK candidate observation, not accepted read authority. */
    public record Candidate(LanceBlobStageInventory inventory, LanceReadObjectReceipt manifest,
            LanceReadObjectReceipt transaction, List<LanceReadObjectReceipt> dataAndMedia,
            String membershipSha256, Optional<LanceReadObjectReceipt> segmentManifest) {
        public Candidate(LanceBlobStageInventory inventory, LanceReadObjectReceipt manifest,
                LanceReadObjectReceipt transaction, List<LanceReadObjectReceipt> dataAndMedia,
                String membershipSha256) {
            this(inventory, manifest, transaction, dataAndMedia, membershipSha256, Optional.empty());
        }

        public Candidate {
            dataAndMedia = List.copyOf(dataAndMedia);
            Objects.requireNonNull(segmentManifest);
        }

        public long version() { return inventory.getVersion(); }

        public List<MemberSummary> members() {
            return inventory.getMembersList().stream().map(MemberSummary::of).toList();
        }
    }

    /** Reopen the original ordinal receipts as the format's bounded exact-object read contract. */
    public Candidate candidate(StageReceipts retained) {
        var data = retained.dataAndMedia().iterator();
        var ordered = new ArrayList<ExactReceipt>(targets.size());
        for (var member : inventory.getMembersList()) {
            switch (member.getRole()) {
                case MANIFEST -> ordered.add(retained.manifest());
                case TRANSACTION -> ordered.add(retained.transaction());
                case SEGMENT_MANIFEST -> ordered.add(retained.segmentManifest().orElseThrow());
                case DATA, MEDIA -> {
                    if (!data.hasNext()) {
                        throw new IllegalArgumentException("Missing retained candidate data receipt");
                    }
                    ordered.add(data.next());
                }
                default -> throw new IllegalStateException("Unverified staged candidate role");
            }
        }
        if (data.hasNext()) {
            throw new IllegalArgumentException("Unexpected retained candidate data receipt");
        }
        var original = verifyReceipts(ordered.iterator());
        if (!original.membership().digest(scope).equals(retained.membership().digest(scope))
                || !original.segmentManifest().equals(retained.segmentManifest())) {
            throw new IllegalArgumentException("Retained candidate membership differs from its original receipts");
        }
        var root = scope.tableRoot();
        return new Candidate(inventory, NativeDatasetReadReceiptCodec.encodeObject(root, original.manifest()),
                NativeDatasetReadReceiptCodec.encodeObject(root, original.transaction()),
                original.dataAndMedia().stream()
                        .map(receipt -> NativeDatasetReadReceiptCodec.encodeObject(root, receipt)).toList(),
                original.membership().digest(scope), original.segmentManifest()
                        .map(receipt -> NativeDatasetReadReceiptCodec.encodeObject(root, receipt)));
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

    /**
     * Original publication eligibility remains singleton even though the
     * private wire can represent a field selection.
     */
    static boolean qualifiedField(LanceBlobStageInventory report) {
        return report.getBlobFieldIdsCount() == 1 && report.getBlobFieldIds(0) >= 0;
    }

    /** Check the actual newly closed inventory against its independently retained original parent. */
    public void requireAppendParent(LanceBlobAppendParent parent) {
        if (inventory.getVersion() != Math.addExact(parent.snapshot().version(), 1)
                || inventory.getRows() <= parent.rows()
                || !inventory.getPhysicalSchemaSha256().equals(parent.wire().getSnapshot()
                        .getPhysicalSchemaSha256().getDigest())
                || !inventory.getSemanticSchemaSha256().equals(parent.wire().getSemanticSchemaSha256())
                || inventory.getBlobFieldIds(0) != parent.wire().getBlobFieldId()) {
            throw new IllegalArgumentException("Native Blob APPEND inventory differs from its accepted parent");
        }
        if (parent.wire().hasSegmentManifest() && inventory.getMembersList().stream()
                .noneMatch(member -> member.getRole() == Member.Role.SEGMENT_MANIFEST)) {
            throw new IllegalArgumentException("Blob APPEND cannot omit its original version segment manifest");
        }
        long bytes = parent.memberBytes();
        int count = parent.members().size();
        var oldPaths = parent.members().stream().map(ExactReceipt::uri)
                .collect(java.util.stream.Collectors.toSet());
        for (var member : inventory.getMembersList()) {
            if (member.getRole() == Member.Role.DATA || member.getRole() == Member.Role.MEDIA) {
                if (oldPaths.contains(scope.tableRoot() + "/" + member.getRelativePath())) {
                    throw new IllegalArgumentException("Blob APPEND newly staged member overlaps its original parent");
                }
                bytes = Math.addExact(bytes, member.getSizeBytes());
                count++;
            }
        }
        if (bytes > LanceBlobCandidateCodec.MAX_STAGE_BYTES || count > LanceBlobAppendParent.MAX_MEMBERS) {
            throw new IllegalArgumentException("Blob APPEND exceeds its original complete inventory grant");
        }
    }

    /** Only the original accepted, append-only singleton cohort can map logical rows by prefix. */
    public record AcceptedField(int id, long rows) {
        public AcceptedField {
            if (id < 0 || rows <= 0 || rows > MAX_ROWS) {
                throw new IllegalArgumentException("Invalid accepted Blob field or row bound");
            }
        }
    }

    /** Bind the immutable SDK field and append row count to a retained publication. */
    public static AcceptedField acceptedField(org.pangrova.connector.api.metadata.AcceptedSourceSnapshot source,
            byte[] inventoryBytes) {
        var report = parseInventory(inventoryBytes);
        if (!qualifiedField(report)
                || !(source.datasetUri().startsWith("s3://") || source.datasetUri().startsWith("oss://"))
                || source.exactRevisionScopeSha256().isBlank() || report.getVersion() != source.version()
                || !report.getPhysicalSchemaSha256().equals(ByteString.copyFrom(source.schemaSha256()))
                || !report.getPublicationIntentSha256().equals(
                        ByteString.copyFrom(HexFormat.of().parseHex(source.membershipId())))) {
            throw new IllegalArgumentException("Blob inventory differs from the retained publication");
        }
        return new AcceptedField(report.getBlobFieldIds(0), report.getRows());
    }

    private static LanceBlobStageInventory parseInventory(byte[] bytes) {
        if (bytes == null || bytes.length == 0 || bytes.length > MAX_WIRE) {
            throw new IllegalArgumentException("Invalid managed Blob inventory size");
        }
        try {
            var inventory = LanceBlobStageInventory.parseFrom(bytes);
            LanceBlobExtentProfile.requireLegacyInventory(inventory);
            if (inventory.hasProducerSegmentSeal()) {
                LanceBlobCandidateCodec.requireSegmentSeal(inventory.getRows(), inventory.getProducerSegmentSeal());
            }
            LanceBlobCandidateCodec.requireProducerTree(inventory);
            return inventory;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Invalid Native managed Blob inventory", malformed);
        }
    }

    /** Checks the staged inventory against the original publication and its bounds. */
    public static LanceBlobStageEvidence verify(SourcePublicationReservation reservation, Expected expected,
            byte[] originalResponse) {
        if ((reservation.base().version() == 0) != reservation.baseSnapshot().isEmpty()
                || !Sha256Digests.isSha256Hex(reservation.exactRevisionScopeSha256())) {
            throw new IllegalArgumentException("Managed Blob requires a bounded exact original candidate");
        }
        var report = parseInventory(originalResponse);
        var id = expected.transaction();
        var uuid = ByteBuffer.allocate(16).putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits());
        // Each binding is reported by name: one operator is rejected because Native published a different
        // transaction than the Coordinator issued, and a shared message cannot distinguish that from a
        // truncated inventory, which are opposite operator responses.
        if (!report.getPublicationIntentSha256().equals(ByteString.copyFrom(
                HexFormat.of().parseHex(reservation.fingerprint())))) {
            throw new IllegalArgumentException(
                    "Native managed Blob inventory intent differs from its original CREATE intent");
        }
        if (!report.getTransactionUuid().equals(ByteString.copyFrom(uuid.array()))) {
            throw new IllegalArgumentException(
                    "Native managed Blob inventory transaction differs from its original CREATE transaction");
        }
        if (report.getTimestampNanos() != expected.timestampNanos()) {
            throw new IllegalArgumentException(
                    "Native managed Blob inventory timestamp differs from its original CREATE timestamp");
        }
        if (report.getVersion() != Math.addExact(reservation.base().version(), 1)) {
            throw new IllegalArgumentException(
                    "Native managed Blob inventory version is not the successor of its original CREATE base");
        }
        if (report.getRows() <= reservation.base().rows()) {
            throw new IllegalArgumentException(
                    "Native managed Blob inventory rows did not grow over its original CREATE base rows");
        }
        if (report.getRows() > MAX_ROWS) {
            throw new IllegalArgumentException("Native managed Blob inventory rows exceed the bounded domain");
        }
        if (!qualifiedField(report)) {
            throw new IllegalArgumentException(
                    "Native managed Blob inventory Blob field binding differs from its original CREATE grant");
        }
        if (report.getInventorySha256().size() != 32 || report.getSemanticSchemaSha256().size() != 32) {
            throw new IllegalArgumentException("Native managed Blob inventory carries an unsealed digest");
        }
        if (!report.getPhysicalSchemaSha256().equals(ByteString.copyFrom(reservation.base().schemaSha256()))) {
            throw new IllegalArgumentException(
                    "Native managed Blob inventory physical schema differs from its original CREATE schema");
        }
        if (report.getMembersCount() < 3) {
            throw new IllegalArgumentException(
                    "Native managed Blob inventory members are fewer than its original CREATE requires");
        }
        if (report.getMembersCount() > MAX_MEMBERS) {
            throw new IllegalArgumentException("Native managed Blob inventory members exceed the bounded domain");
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
        int segmentManifests = 0;
        int data = 0;
        int dataAndMedia = 0;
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
                case SEGMENT_MANIFEST -> {
                    segmentManifests++;
                    if (size > 1024) throw new IllegalArgumentException("Original segment manifest exceeds its bound");
                    metadata += size;
                }
                case DATA -> {
                    data++;
                    dataAndMedia++;
                    stage += size;
                }
                case MEDIA -> {
                    dataAndMedia++;
                    stage += size;
                }
                default -> throw new IllegalArgumentException("Unknown SDK member role");
            }
            digest.update(ByteBuffer.allocate(8).putInt(member.getRoleValue()).putInt(bytes.size()).array());
            digest.update(bytes.asReadOnlyByteBuffer());
            digest.update(ByteBuffer.allocate(8).putLong(size).array());
            digest.update(member.getSha256().asReadOnlyByteBuffer());
            prior = bytes;
        }
        if (manifests != 1 || transactions != 1 || segmentManifests > 1
                || (segmentManifests == 1 && !report.hasProducerSegmentSeal())
                || (report.hasProducerTreeSeal() && segmentManifests != 1)
                || data == 0 || dataAndMedia > MAX_DATA_MEMBERS || stage > expected.stageBytes()
                || metadata > expected.metadataBytes() || stage + metadata != report.getTotalBytes()
                || !MessageDigest.isEqual(digest.digest(), report.getInventorySha256().toByteArray())) {
            throw new IllegalArgumentException("Incomplete or inconsistent original staged Blob inventory");
        }
        return new LanceBlobStageEvidence(report, targets,
                new CatalogObjectMembership.Scope(reservation.exactRevisionScopeSha256(), root));
    }

    static String segmentManifestPath(String intent, String sha256) {
        if (!Sha256Digests.isSha256Hex(intent) || !Sha256Digests.isSha256Hex(sha256)) {
            throw new IllegalArgumentException("Invalid original Blob segment manifest identity");
        }
        return "_pangrova/blob-segments/" + intent + "/" + sha256 + ".bin";
    }

    private static boolean matches(Member member, SourcePublicationReservation reservation, Expected expected) {
        String path = member.getRelativePath();
        return switch (member.getRole()) {
            case MANIFEST -> path.equals(reservation.manifestRelativePath());
            case TRANSACTION -> path.equals("_transactions/" + reservation.base().version()
                    + "-" + expected.transaction() + ".txn");
            case DATA -> path.startsWith("data/");
            case MEDIA -> path.startsWith("_blobs/");
            case SEGMENT_MANIFEST -> path.equals(segmentManifestPath(reservation.fingerprint(),
                    HexFormat.of().formatHex(member.getSha256().toByteArray())));
            default -> false;
        };
    }
}
