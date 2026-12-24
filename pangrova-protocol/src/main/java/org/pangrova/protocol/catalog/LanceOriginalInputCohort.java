package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobMemberProofVerifier.MemberProof;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceBlobLegacyMemberOrigin;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;
import org.pangrova.protocol.v2.LanceBlobAppendBase;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LanceBlobPlacement;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;
import org.pangrova.protocol.v2.LanceOriginalArrowInputFragment;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Reconstructs the canonical Blob input request and original Worker issuance evidence.
 * The persistence owner independently joins every elected winner to its durable finished/retired event.
 */
public final class LanceOriginalInputCohort {
    private static final int MAX_WIRE = 16 * 1024 * 1024;
    private static final int MAX_WINNERS = 256;
    private static final long MAX_EXTENT_TOTAL_ROWS = 1L << 32;

    private LanceOriginalInputCohort() {}

    /** Exact immutable creator of an accepted bounded legacy member. */
    public record LegacyMemberOrigin(ExactReceipt receipt, String membershipId, long version, String role) {
        public LegacyMemberOrigin {
            Objects.requireNonNull(receipt);
            if (!Sha256Digests.isSha256Hex(membershipId) || version <= 0
                    || (!"DATA".equals(role) && !"MEDIA".equals(role))) {
                throw new IllegalStateException(
                        "Original accepted Blob extent parent evidence is unavailable or differs");
            }
        }

        public int roleNumber() {
            return LanceBlobStageInventory.Member.Role.valueOf(role).getNumber();
        }
    }

    /** Retain the original canonical catalog binding without exposing the wire type to persistence. */
    public static final class ExtentWriteCatalog {
        private final CatalogExecutionBinding catalog;

        private ExtentWriteCatalog(CatalogExecutionBinding catalog) {
            this.catalog = catalog;
        }

        public LanceBlobExtentSuccessorParent parent(AcceptedSourceSnapshot reference,
                AcceptedSourceClosure closure, ByteString semanticSchema) {
            return LanceBlobExtentSuccessorParent.original(reference, closure, semanticSchema, catalog);
        }
    }

    /** Capture the same original immutable successor catalog from its canonical binding. */
    public static ExtentWriteCatalog successorCatalog(byte[] wire) {
        try {
            var binding = WriteOutputBinding.parseFrom(wire);
            if (!binding.hasLance() || !Arrays.equals(binding.toByteArray(), wire)) {
                throw new IllegalArgumentException("Extent successor requires its original immutable write binding");
            }
            return new ExtentWriteCatalog(binding.getLance().getCatalog());
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original extent successor binding", malformed);
        }
    }

    /** Genesis validation precedes the independently elected original request, as before. */
    public static GenesisRequest genesisRequest(byte[] wire, SourcePublicationReservation reservation) {
        try {
            var binding = WriteOutputBinding.parseFrom(wire);
            var lance = binding.getLance();
            if (!binding.hasLance() || !Arrays.equals(binding.toByteArray(), wire)
                    || !binding.getUnknownFields().asMap().isEmpty() || !lance.getUnknownFields().asMap().isEmpty()
                    || lance.getOperation() != LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                    || lance.getExpectedReadVersion() != 0 || lance.hasBaseSnapshot()
                    || !lance.hasOriginalInputAllocation() || lance.hasOriginalInputTask() || lance.hasOrdinaryFile()
                    || reservation.base().rows() != 0 || reservation.baseSnapshot().isPresent()
                    || reservation.receiptProtocol() != SourcePublicationReservation.WINNER_CHECKSUM_V3) {
                throw new IllegalArgumentException("Original extent CREATE requires its elected eager genesis input");
            }
            return new GenesisRequest(reservation, lance.getCatalog());
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original extent CREATE binding", malformed);
        }
    }

    public static final class GenesisRequest {
        private final SourcePublicationReservation reservation;
        private final CatalogExecutionBinding catalog;

        private GenesisRequest(SourcePublicationReservation reservation, CatalogExecutionBinding catalog) {
            this.reservation = reservation;
            this.catalog = catalog;
        }

        /** Assemble genesis only after the original elected input was independently verified. */
        public LanceBlobStageAuthority.ExtentInput complete(InputRequest original) {
            if (original.appendParent().isPresent() || !original.datasetUri().equals(reservation.base().datasetUri())) {
                throw new IllegalArgumentException("Original extent CREATE cannot inherit data");
            }
            var genesis = LanceBlobExtentProfile.genesis(reservation, catalog);
            var request = original.wireRequest().toBuilder()
                    .setClosureProfile(LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK)
                    .setCreateReservation(genesis.reservation()).build();
            if (request.getSerializedSize() > MAX_WIRE) {
                throw new IllegalArgumentException("Original extent CREATE request exceeds its existing bound");
            }
            return new LanceBlobStageAuthority.ExtentInput(new InputRequest(request, original.datasetUri()), genesis);
        }
    }

    /** Extend only the accepted bounded legacy cohort; no independent source ownership. */
    public static LanceBlobStageAuthority.ExtentInput extentConversion(InputRequest original,
            AcceptedSourceClosure closure, LanceBlobExtentStageSeal.PriorExtent prior,
            List<LegacyMemberOrigin> origins) {
        var parent = original.appendParent().orElseThrow();
        var retained = origins.stream().map(LegacyMemberOrigin::receipt).toList();
        if (!closure.publication().equals(SourceRetentionIdentity.from(parent.snapshot()))
                || !parent.members().equals(retained) || parent.rows() != prior.rows()
                || parent.wire().getBlobFieldId() != prior.field()
                || !parent.wire().getSemanticSchemaSha256().equals(prior.semanticSchema())
                || parent.memberBytes() != prior.bytes()
                || Math.addExact(parent.rows(), original.rows()) > LanceBlobAppendParent.MAX_ROWS
                || !prior.packSha256().isEmpty()) {
            throw new IllegalArgumentException(
                    "Original extent origins differ from the bounded accepted legacy parent");
        }
        var input = original.wireRequest().toBuilder()
                .setClosureProfile(LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK);
        var wireParent = parent.wire().toBuilder();
        for (int ordinal = 0; ordinal < origins.size(); ordinal++) {
            var origin = origins.get(ordinal);
            wireParent.addLegacyOrigins(LanceBlobLegacyMemberOrigin.newBuilder()
                    .setRelativePath(parent.wire().getReceipts().getObjects(ordinal).getRelativePath())
                    .setRole(origin.roleNumber()).setCreatedVersion(origin.version())
                    .setCreatedIntentSha256(ByteString.copyFrom(HexFormat.of().parseHex(origin.membershipId()))));
        }
        var request = input.setAppendBase(wireParent).build();
        if (request.getSerializedSize() > MAX_WIRE) {
            throw new IllegalArgumentException("Original extent conversion input exceeds its existing request bound");
        }
        return new LanceBlobStageAuthority.ExtentInput(new InputRequest(request, original.datasetUri()), prior);
    }

    /** The immutable elected request, not an admission grant; only the dispatch owner needs its wire form. */
    public record InputRequest(LanceBlobStageInputRequest wireRequest, String datasetUri) {
        public InputRequest {
            Objects.requireNonNull(wireRequest);
            Objects.requireNonNull(datasetUri);
        }

        public long rows() { return wireRequest.getRows(); }

        public boolean externalRetainedMedia() {
            var allocation = wireRequest.getAllocation();
            return allocation.hasRetainedMedia() && allocation.getRetainedMedia().getExternalReference();
        }

        public byte[] sha256() { return Sha256Digests.sha256().digest(wireRequest.toByteArray()); }

        /** Exact selected carrier/payload proof plan from the same elected retained-media input. */
        public Optional<ExtentMediaReceipts> extentMediaReceipts() {
            var allocation = wireRequest.getAllocation();
            return allocation.hasRetainedMedia()
                    ? Optional.of(ExtentMediaReceipts.fromWire(allocation.getRetainedMedia())) : Optional.empty();
        }

        /** Reopen the exact parent already included in the canonical original request. */
        public Optional<LanceBlobAppendParent> appendParent() {
            if (!wireRequest.hasAppendBase()) return Optional.empty();
            var parent = wireRequest.getAppendBase();
            LanceBlobExtentProfile.requireLegacyAppend(parent);
            return Optional.of(LanceBlobAppendParent.decode(parent, parent.getSnapshot().getCatalog(), datasetUri,
                    HexFormat.of().formatHex(parent.getSnapshot().getExactRevisionScopeSha256().toByteArray())));
        }
    }

    /** The original ordered exact retained-media proofs and expected wire receipts, not a read grant. */
    public static final class ExtentMediaReceipts {
        private record MediaReceipt(MemberProof proof, LanceReadObjectReceipt receipt) {}

        private final List<MediaReceipt> selected;

        private ExtentMediaReceipts(List<MediaReceipt> selected) {
            this.selected = List.copyOf(selected);
        }

        private static ExtentMediaReceipts fromWire(OriginalArrowRetainedMediaInput media) {
            var selection = media.getSelection();
            if (selection.getMemberProofsCount() != selection.getDescriptorObjectsCount()) {
                throw new IllegalArgumentException("Original extent media lacks its exact carrier proofs");
            }
            var selected = new java.util.TreeMap<String, MediaReceipt>();
            for (int i = 0; i < selection.getMemberProofsCount(); i++) {
                put(selected, selection.getMemberProofs(i), selection.getDescriptorObjects(i));
            }
            if (media.hasPayloadMemberProof()) {
                put(selected, media.getPayloadMemberProof(), media.getPayload());
            } else {
                var inline = selected.get(media.getPayload().getRelativePath());
                if (inline == null || inline.proof().wire().getRole() != 3
                        || !inline.receipt().equals(media.getPayload())
                        || media.getOriginalPlan().getBlobDescriptor().getPlacement()
                                != LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE) {
                    throw new IllegalArgumentException("Original extent inline media lacks its exact DATA carrier");
                }
            }
            return new ExtentMediaReceipts(List.copyOf(selected.values()));
        }

        private static void put(java.util.Map<String, MediaReceipt> selected, LanceBlobMemberProof proof,
                LanceReadObjectReceipt receipt) {
            var next = new MediaReceipt(MemberProof.fromWire(proof), receipt);
            var existing = selected.putIfAbsent(proof.getRelativePath(), next);
            if (!proof.getRelativePath().equals(receipt.getRelativePath())
                    || (existing != null && !existing.equals(next))) {
                throw new IllegalArgumentException("Original extent media carrier receipts disagree");
            }
        }

        public List<MemberProof> proofs() {
            return selected.stream().map(MediaReceipt::proof).toList();
        }

        /** Compare the exact original canonical wire receipts from the selected authorized creators. */
        public void requireActual(AcceptedSourceSnapshot reference, List<ExactReceipt> actual) {
            var encoded = actual.stream()
                    .map(receipt -> NativeDatasetReadReceiptCodec.encodeObject(reference.datasetUri(), receipt))
                    .toList();
            if (!encoded.equals(selected.stream().map(MediaReceipt::receipt).toList())) {
                throw new IllegalArgumentException("Original extent media differs from its retained creator receipts");
            }
        }
    }

    /** Original durable retained media scope. Not a read or release authority. */
    public record RetainedMedia(org.pangrova.connector.api.metadata.AcceptedSourceSnapshot source,
            org.pangrova.connector.api.index.SnapshotPinOwner owner, String column, String executionId,
            org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput wire) {}

    /** Reopen the selected hold solely from the original canonical write binding. */
    public static Optional<RetainedMedia> retainedMedia(byte[] writeBinding) {
        try {
            var binding = WriteOutputBinding.parseFrom(writeBinding);
            if (!binding.hasLance() || !binding.getLance().hasOriginalInputAllocation()
                    || !binding.getLance().getOriginalInputAllocation().hasRetainedMedia()) {
                return Optional.empty();
            }
            var original = binding.getLance();
            var media = original.getOriginalInputAllocation().getRetainedMedia();
            var source = NativeLanceBlobCodec.requireOriginalInput(media, original);
            return Optional.of(new RetainedMedia(source,
                    org.pangrova.connector.api.index.SnapshotPinOwner.forOriginalRetainedMedia(media.getExecutionId()),
                    media.getDestinationColumn(), media.getExecutionId(), media));
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Malformed original retained-media binding", invalid);
        }
    }

    /** Reopen the separate source only from the durable canonical write identity. */
    public static Optional<OriginalRetainedFile> retainedFile(byte[] writeBinding, String execution, String tenant) {
        try {
            var write = WriteOutputBinding.parseFrom(writeBinding).getLance();
            if (!write.getOriginalInputAllocation().hasRetainedFile()) return Optional.empty();
            OriginalArrowInputAllocationCodec.requireRetainedFile(write, execution, tenant);
            return Optional.of(OriginalRetainedFile.require(write.getOriginalInputAllocation().getRetainedFile(),
                    execution, tenant));
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Malformed retained FILE binding", invalid);
        }
    }

    /** One original canonical attempt and exact physical inventory for the durable join. */
    public static final class NativeWinnerIssuance {
        private final TaskAttemptId attempt;
        private final PhysicalWriteIssuance inventory;

        private NativeWinnerIssuance(TaskAttemptId attempt, PhysicalWriteIssuance inventory) {
            this.attempt = attempt;
            this.inventory = inventory;
        }

        public String executionId() { return attempt.getQueryOrJobId(); }

        public String taskId() { return attempt.getTaskId(); }

        public PhysicalWriteIssuance inventory() { return inventory; }

        /** Confirms the exact original canonical Worker issuance and its durable owner. */
        public boolean matchesOriginalSeal(byte[] bytes, String ownerId, String ownerIncarnation, long token) {
            try {
                var seal = TaskAdmissionSealRequest.parseFrom(bytes);
                CanonicalTaskAdmissionSeals.validate(seal, taskId());
                var owner = attempt.getExecutionOwner();
                return seal.getAttempt().equals(attempt) && attempt.hasWorkerExecutionIdentity()
                        && owner.getOwnerId().equals(ownerId)
                        && owner.getOwnerIncarnation().equals(ownerIncarnation)
                        && owner.getFencingToken() == token;
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Malformed retained Native original-input issuance", malformed);
            }
        }
    }

    public record ElectedInputs(InputRequest request, List<NativeWinnerIssuance> issuances) {
        public ElectedInputs {
            Objects.requireNonNull(request);
            issuances = List.copyOf(issuances);
        }
    }

    /** Reopens the exact original binding and bounded elected cohort without consulting current files. */
    public static ElectedInputs reopen(String tenant, String queryId, String qualifiedTable,
            byte[] writeBinding, List<byte[]> fragments, SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected grant) {
        return reopen(tenant, queryId, qualifiedTable, writeBinding, fragments, reservation, grant, Optional.empty());
    }

    /** The original accepted Blob parent is independently reopened from the catalog owner. */
    public static ElectedInputs reopen(String tenant, String queryId, String qualifiedTable,
            byte[] writeBinding, List<byte[]> fragments, SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected grant, Optional<LanceBlobAppendParent> parent) {
        return reopen(tenant, queryId, qualifiedTable, writeBinding, fragments, reservation, grant, parent,
                Optional.empty());
    }

    /** Same original bounded elected cohort with a current independently retained typed parent. */
    public static ElectedInputs reopenExtentSuccessor(String tenant, String queryId, String qualifiedTable,
            byte[] writeBinding, List<byte[]> fragments, SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected grant, LanceBlobExtentSuccessorParent parent) {
        var original = reservation.baseSnapshot().orElseThrow();
        if (reservation.base().rows() != parent.rows()
                || reservation.base().version() != parent.snapshot().version()
                || !org.pangrova.protocol.source.SourceSnapshotCodec.encodeExtent(
                        original, parent.wire().getSnapshot().getCatalog()).equals(parent.wire().getSnapshot())) {
            throw new IllegalArgumentException("Extent successor differs from its original reservation");
        }
        return reopen(tenant, queryId, qualifiedTable, writeBinding, fragments, reservation, grant, Optional.empty(),
                Optional.of(parent));
    }

    private static ElectedInputs reopen(String tenant, String queryId, String qualifiedTable,
            byte[] writeBinding, List<byte[]> fragments, SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected grant, Optional<LanceBlobAppendParent> parent,
            Optional<LanceBlobExtentSuccessorParent> extentParent) {
        Optional<LanceBlobAppendBase> originalParent = extentParent.map(LanceBlobExtentSuccessorParent::wire)
                .or(() -> parent.map(LanceBlobAppendParent::wire));
        var original = parseLanceBinding(writeBinding, reservation, originalParent);
        if (!original.hasOriginalInputAllocation() || original.hasOriginalInputTask()) {
            throw new IllegalStateException("Blob stage requires the durable original input allocation");
        }
        var allocation = original.getOriginalInputAllocation();
        if (fragments.isEmpty() || fragments.size() > MAX_WINNERS) {
            throw new IllegalStateException("Blob stage requires its complete bounded elected input cohort");
        }
        var winners = new ArrayList<LanceOriginalArrowInputFragment>();
        var issuances = new ArrayList<NativeWinnerIssuance>();
        var partitions = new HashSet<String>();
        var taskIds = new HashSet<String>();
        var objectIds = new HashSet<String>();
        var locations = new HashSet<String>();
        long rows = 0;
        long bytes = 0;
        long wire = allocation.getSerializedSize();
        for (byte[] fragment : fragments) {
            wire += fragment.length;
            if (wire > MAX_WIRE) {
                throw new IllegalStateException("Original Arrow winner metadata exceeds the stage request");
            }
            var winner = decode(fragment);
            OriginalArrowInputReceiptCodec.reopen(original, winner);
            var attempt = winner.getTaskAttempt();
            if (!attempt.getQueryOrJobId().equals(queryId)
                    || !taskIds.add(attempt.getTaskId())
                    || !partitions.add(attempt.getStageId() + ":" + attempt.getPartitionId())
                    || winner.getRowsWritten() > allocation.getMaximumRows() - rows
                    || winner.getInputBytes() > allocation.getMaximumTotalBytes() - bytes) {
                throw new IllegalStateException("Original Arrow winners differ from the elected input cohort");
            }
            issuances.add(new NativeWinnerIssuance(attempt, inventory(tenant, qualifiedTable, original, winner)));
            for (var object : winner.getObjectsList()) {
                if (!locations.add(object.getOpaqueUri()) || !objectIds.add(object.getObjectId())
                        || locations.size() > allocation.getMaximumObjects()) {
                    throw new IllegalStateException("Original Arrow input object cohort is not unique and bounded");
                }
            }
            rows += winner.getRowsWritten();
            bytes += winner.getInputBytes();
            winners.add(winner);
        }
        // The write fingerprint covers an unordered multiset. Restore the
        // physical input order independently of Coordinator report arrival.
        winners.sort(Comparator.comparingInt((LanceOriginalArrowInputFragment value) ->
                value.getTaskAttempt().getStageId()).thenComparingInt(value ->
                        value.getTaskAttempt().getPartitionId()));
        var transaction = ByteBuffer.allocate(16).putLong(grant.transaction().getMostSignificantBits())
                .putLong(grant.transaction().getLeastSignificantBits()).array();
        var builder = LanceBlobStageInputRequest.newBuilder()
                .setPublicationIntentSha256(ByteString.copyFrom(HexFormat.of().parseHex(reservation.fingerprint())))
                .setTransactionUuid(ByteString.copyFrom(transaction)).setTimestampNanos(grant.timestampNanos())
                .setStageBytes(grant.stageBytes()).setMetadataBytes(grant.metadataBytes())
                .setAllocation(allocation).addAllWinners(winners).setRows(rows).setInputObjectBytes(bytes);
        originalParent.ifPresent(builder::setAppendBase);
        if (extentParent.isPresent()) {
            builder.setClosureProfile(LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK);
        }
        var request = builder.build();
        if (allocation.hasRetainedMedia()) {
            var media = allocation.getRetainedMedia();
            if (extentParent.isPresent()) {
                NativeLanceBlobCodec.requireOriginalExtentInputParent(media, original, extentParent.orElseThrow());
            } else {
                NativeLanceBlobCodec.requireOriginalInputParent(media, original, parent.orElseThrow());
            }
            if (rows != 1 || winners.size() != 1 || !media.getExecutionId().equals(queryId)
                    || media.getRangeLength() > grant.stageBytes() - bytes) {
                throw new IllegalArgumentException("Retained media differs from its original singleton winner grant");
            }
        }
        if (allocation.hasRetainedFile()) {
            OriginalArrowInputAllocationCodec.requireRetainedFile(original, queryId, tenant);
            if (originalParent.isEmpty() || rows != 1 || winners.size() != 1
                    || allocation.getRetainedFile().getRevision().getSizeBytes() > grant.stageBytes() - bytes) {
                throw new IllegalArgumentException("Retained FILE differs from its original singleton winner");
            }
        }
        long rowBudget = extentParent.isPresent()
                ? Math.min(LanceBlobAppendParent.MAX_ROWS,
                        MAX_EXTENT_TOTAL_ROWS - extentParent.orElseThrow().rows())
                : LanceBlobAppendParent.MAX_ROWS - parent.map(LanceBlobAppendParent::rows).orElse(0L);
        if (rows == 0 || rows > rowBudget || request.getSerializedSize() > MAX_WIRE) {
            throw new IllegalStateException("Original Arrow input stage request is empty or exceeds its bound");
        }
        return new ElectedInputs(new InputRequest(request, original.getDatasetUri()), issuances);
    }

    private static LanceWriteBinding parseLanceBinding(byte[] writeBinding,
            SourcePublicationReservation reservation, Optional<LanceBlobAppendBase> parent) {
        try {
            var binding = WriteOutputBinding.parseFrom(writeBinding);
            var lance = binding.getLance();
            boolean originalOperation = parent.map(value ->
                            lance.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                            && lance.getExpectedReadVersion() == reservation.base().version()
                            && lance.getBaseSnapshot().equals(value.getSnapshot()))
                    .orElseGet(() -> lance.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                            && lance.getExpectedReadVersion() == 0 && reservation.base().version() == 0);
            if (!binding.hasLance() || !originalOperation
                    || !lance.getSchemaFenceSha256().equals(Checksum.newBuilder()
                            .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                            .setDigest(ByteString.copyFrom(reservation.base().schemaSha256())).build())) {
                throw new IllegalArgumentException("Managed Blob stage requires its original write operation");
            }
            return lance;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original Lance write binding", malformed);
        }
    }

    private static LanceOriginalArrowInputFragment decode(byte[] bytes) {
        try {
            var fragment = LanceOriginalArrowInputFragment.parseFrom(bytes);
            if (!Arrays.equals(bytes, fragment.toByteArray())) {
                throw new IllegalArgumentException("Original Arrow winner is not its canonical retained receipt");
            }
            return fragment;
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Malformed original Arrow winner receipt", invalid);
        }
    }

    private static PhysicalWriteIssuance inventory(String tenant, String qualifiedTable, LanceWriteBinding original,
            LanceOriginalArrowInputFragment winner) {
        var catalog = original.getCatalog();
        var issued = winner.getIssuedTask();
        var hex = HexFormat.of();
        return new PhysicalWriteIssuance(tenant, catalog.getConnectorProvider(), catalog.getCatalogName(),
                catalog.getCatalogIncarnationId(), catalog.getCatalogRevision(),
                qualifiedTable,
                hex.formatHex(original.getOutputHandle().getPayloadChecksum().getDigest().toByteArray()),
                original.getExpectedReadVersion(), original.getWriteId(), original.getGeneration(),
                issued.getObjectUris(0), hex.formatHex(winner.getAllocationSha256().getDigest().toByteArray()),
                issued.getObjectUrisCount() == 1 ? List.of() : issued.getObjectUrisList());
    }
}
