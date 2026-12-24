package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;
import org.pangrova.protocol.v2.LanceBlobAppendBase;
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

    /** The immutable elected request, not an admission grant; only the dispatch owner needs its wire form. */
    public record InputRequest(LanceBlobStageInputRequest wireRequest, String datasetUri) {
        public InputRequest {
            Objects.requireNonNull(wireRequest);
            Objects.requireNonNull(datasetUri);
        }

        public long rows() { return wireRequest.getRows(); }

        public byte[] sha256() { return Sha256Digests.sha256().digest(wireRequest.toByteArray()); }

        /** Reopen the exact parent already included in the canonical original request. */
        public Optional<LanceBlobAppendParent> appendParent() {
            if (!wireRequest.hasAppendBase()) return Optional.empty();
            var parent = wireRequest.getAppendBase();
            LanceBlobExtentProfile.requireLegacyAppend(parent);
            return Optional.of(LanceBlobAppendParent.decode(parent, parent.getSnapshot().getCatalog(), datasetUri,
                    HexFormat.of().formatHex(parent.getSnapshot().getExactRevisionScopeSha256().toByteArray())));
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
        if (extentParent.isPresent() && (allocation.hasRetainedMedia() || allocation.hasRetainedFile())) {
            throw new IllegalArgumentException("Extent successor requires original eager APPEND inputs");
        }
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
            NativeLanceBlobCodec.requireOriginalInputParent(media, original, parent.orElseThrow());
            if (rows != 1 || winners.size() != 1 || !media.getExecutionId().equals(queryId)
                    || media.getRangeLength() > grant.stageBytes() - bytes) {
                throw new IllegalArgumentException("Retained media differs from its original singleton winner grant");
            }
        }
        if (allocation.hasRetainedFile()) {
            OriginalArrowInputAllocationCodec.requireRetainedFile(original, queryId, tenant);
            if (parent.isEmpty() || rows != 1 || winners.size() != 1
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
