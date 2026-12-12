package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.cdc.CdcEventIdentity;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.connector.api.data.RealtimeCdcEventStage;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity.OffsetRange;
import org.pangrova.protocol.source.RealtimeEventOutputCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.RealtimeEventStageReceipt;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;

/** Canonical compact original Worker event locators; this codec never carries Arrow bytes. */
public final class RealtimeEventStageReceipts {
    public static final int MAX_FRAGMENT_BYTES = 16 * 1024 * 1024;

    private RealtimeEventStageReceipts() {}

    private static RealtimeEventStageReceipt.Builder original(TaskRequest request) {
        var cdc = request.getCdcIngest();
        var event = RealtimeEventOutputCodec.requireTask(request);
        return RealtimeEventStageReceipt.newBuilder().setAttempt(request.getAttempt())
                .setCanonicalRequestSha256(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(request)))
                .setAllocationId(event.writeId().toString()).setSourceProvider(cdc.getSourceProvider())
                .setSourceIncarnation(cdc.getSourceIncarnation());
    }

    public static RealtimeEventStageReceipt empty(TaskRequest request) {
        return original(request).setEmpty(true).build();
    }

    /** The actual task and complete source record batch determine the original staging target. */
    public static RealtimeEventStageReceipt template(TaskRequest request, RealtimeCdcEventStage.Batch batch) {
        var allocation = RealtimeEventOutputCodec.requireTask(request);
        if (!batch.source().provider().equals(request.getCdcIngest().getSourceProvider())
                || !batch.source().incarnation().equals(request.getCdcIngest().getSourceIncarnation())
                || batch.ipc().remaining() > MAX_FRAGMENT_BYTES) {
            throw new IllegalArgumentException("Event fragment differs from its actual admitted source and grant");
        }
        var hash = HexFormat.of();
        var original = original(request);
        var shard = ByteBuffer.allocate(16).putLong(batch.shardId().getMostSignificantBits())
                .putLong(batch.shardId().getLeastSignificantBits());
        var receipt = original.setTopic(batch.topic()).setPartition(batch.partition())
                .setFirstOffset(batch.firstOffset()).setLastOffsetExclusive(batch.lastOffsetExclusive())
                .setRows(batch.rows()).setShardId(ByteString.copyFrom(shard.array()))
                .setContentSha256(ByteString.copyFrom(hash.parseHex(batch.sha256())))
                .setRelativePath(RealtimeEventOutputCodec.fragmentPath(allocation,
                        hash.formatHex(original.getCanonicalRequestSha256().toByteArray()), batch.sha256())).build();
        requireTemplate(request, receipt);
        return receipt;
    }

    /** Checks the exact original task and admitted interval without reading or reserving any object. */
    public static void requireTemplate(TaskRequest request, RealtimeEventStageReceipt receipt) {
        var cdc = request.getCdcIngest();
        var allocation = RealtimeEventOutputCodec.require(cdc);
        var expected = original(request);
        if (!receipt.getUnknownFields().asMap().isEmpty() || !receipt.getAttempt().equals(expected.getAttempt())
                || !receipt.getCanonicalRequestSha256().equals(expected.getCanonicalRequestSha256())
                || !receipt.getAllocationId().equals(expected.getAllocationId())
                || !receipt.getSourceProvider().equals(expected.getSourceProvider())
                || !receipt.getSourceIncarnation().equals(expected.getSourceIncarnation())
                || receipt.hasOriginalRevision()) {
            throw new IllegalArgumentException("Event receipt differs from the exact original task");
        }
        if (receipt.getEmpty()) {
            if (!receipt.equals(empty(request))) throw new IllegalArgumentException("Malformed empty event result");
            return;
        }
        var hex = HexFormat.of();
        if (receipt.getRows() <= 0 || !canonicalShard(receipt).equals(receipt.getShardId())
                || receipt.getContentSha256().size() != 32
                || receipt.getFirstOffset() < 0 || receipt.getLastOffsetExclusive() <= receipt.getFirstOffset()
                || !receipt.getRelativePath().equals(RealtimeEventOutputCodec.fragmentPath(allocation,
                        hex.formatHex(receipt.getCanonicalRequestSha256().toByteArray()),
                        hex.formatHex(receipt.getContentSha256().toByteArray())))
                || cdc.getRangesList().stream().noneMatch(range -> range.getTopic().equals(receipt.getTopic())
                        && range.getPartition() == receipt.getPartition()
                        && range.getStartOffset() <= receipt.getFirstOffset()
                        && range.getEndOffset() >= receipt.getLastOffsetExclusive())) {
            throw new IllegalArgumentException("Event receipt differs from its exact original source interval");
        }
    }

    /** Independently derives the same logical shard at the immutable receipt boundary. */
    private static ByteString canonicalShard(RealtimeEventStageReceipt receipt) {
        var source = new CdcSourceIncarnation(receipt.getSourceProvider(), receipt.getSourceIncarnation());
        var shard = CdcEventIdentity.shardId(source, receipt.getTopic(), receipt.getPartition());
        return ByteString.copyFrom(ByteBuffer.allocate(16).putLong(shard.getMostSignificantBits())
                .putLong(shard.getLeastSignificantBits()).array());
    }

    /** Attaches only the already observed immutable original provider version. */
    public static RealtimeEventStageReceipt completed(TaskRequest request, RealtimeEventStageReceipt original,
            ExactObjectRevision observed) {
        requireTemplate(request, original);
        var allocation = RealtimeEventOutputCodec.requireTask(request);
        var location = java.net.URI.create(allocation.acceptedBase().datasetUri() + "/" + original.getRelativePath());
        if (original.getEmpty() || observed.sizeBytes() <= 0 || observed.sizeBytes() > MAX_FRAGMENT_BYTES
                || !observed.scopeSha256().equals(allocation.acceptedBase().exactRevisionScopeSha256())
                || !observed.provider().name().equalsIgnoreCase(location.getScheme())
                || !observed.objectKey().equals(location.getRawPath().substring(1))) {
            throw new IllegalArgumentException("Event fragment requires an exact bounded original version");
        }
        return original.toBuilder().setOriginalRevision(ObjectRevisionCodec.encode(observed)).build();
    }

    /** The stored slot template has only compact immutable event metadata, never Arrow or wire-specific storage. */
    public static Fragment fragment(RealtimeEventStageReceipt wire) {
        return new Fragment(wire);
    }

    /** Keeps the original wire identity inside the catalog codec and exposes only neutral slot facts. */
    public static final class Fragment {
        private final RealtimeEventStageReceipt wire;

        private Fragment(RealtimeEventStageReceipt wire) {
            if (wire.getEmpty() || wire.hasOriginalRevision() || !wire.getUnknownFields().asMap().isEmpty()
                    || wire.getContentSha256().size() != 32 || wire.getCanonicalRequestSha256().size() != 32
                    || !canonicalShard(wire).equals(wire.getShardId())) {
                throw new IllegalArgumentException("Event slot requires its original compact stage template");
            }
            this.wire = wire;
        }

        /** Used at the existing private transport codec boundary only. */
        public RealtimeEventStageReceipt wire() { return wire; }
        public String executionId() { return wire.getAttempt().getQueryOrJobId(); }
        public String taskId() { return wire.getAttempt().getTaskId(); }
        public String requestSha256() {
            return HexFormat.of().formatHex(wire.getCanonicalRequestSha256().toByteArray());
        }
        public String allocationId() { return wire.getAllocationId(); }
        public String sourceProvider() { return wire.getSourceProvider(); }
        public String sourceIncarnation() { return wire.getSourceIncarnation(); }
        public String relativePath() { return wire.getRelativePath(); }
        public String topic() { return wire.getTopic(); }
        public int partition() { return wire.getPartition(); }
        public long firstOffset() { return wire.getFirstOffset(); }
        public long lastOffsetExclusive() { return wire.getLastOffsetExclusive(); }
        public int rows() { return wire.getRows(); }
        public String shardHex() { return HexFormat.of().formatHex(wire.getShardId().toByteArray()); }
        public byte[] contentDigest() { return wire.getContentSha256().toByteArray(); }
        public String contentSha256() { return HexFormat.of().formatHex(contentDigest()); }

        /** The historical receipt can only describe the exact retained original issued admission seal. */
        public boolean matchesSeal(byte[] bytes) {
            try {
                var seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.parseFrom(bytes);
                return seal.getAttempt().equals(wire.getAttempt())
                        && seal.getCanonicalRequestChecksum().getDigest().equals(wire.getCanonicalRequestSha256());
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new IllegalArgumentException("Invalid retained original event admission seal", malformed);
            }
        }

        @Override public boolean equals(Object other) {
            return other instanceof Fragment that && wire.equals(that.wire);
        }

        @Override public int hashCode() { return wire.hashCode(); }
    }

    /** Immutable original publication metadata recovered only from the actual frozen journal fragments. */
    public static PublicationStage publication(byte[] bytes) {
        return new PublicationStage(decode(bytes));
    }

    public static final class PublicationStage {
        private final RealtimeEventStageReceipt wire;
        private final Fragment original;
        private final ExactObjectRevision revision;

        private PublicationStage(RealtimeEventStageReceipt wire) {
            if (!wire.getUnknownFields().asMap().isEmpty() || !wire.hasAttempt()
                    || wire.getCanonicalRequestSha256().size() != 32 || wire.getAllocationId().isBlank()
                    || wire.getSourceProvider().isBlank() || wire.getSourceIncarnation().isBlank()) {
                throw new IllegalArgumentException("Invalid original event publication stage");
            }
            if (wire.getEmpty()) {
                var minimal = RealtimeEventStageReceipt.newBuilder().setAttempt(wire.getAttempt())
                        .setCanonicalRequestSha256(wire.getCanonicalRequestSha256())
                        .setAllocationId(wire.getAllocationId()).setSourceProvider(wire.getSourceProvider())
                        .setSourceIncarnation(wire.getSourceIncarnation()).setEmpty(true).build();
                if (!minimal.equals(wire)) throw new IllegalArgumentException("Invalid original empty event stage");
                original = null;
                revision = null;
            } else {
                original = fragment(wire.toBuilder().clearOriginalRevision().build());
                if (!wire.hasOriginalRevision()) {
                    throw new IllegalArgumentException("Original event stage lacks its provider version");
                }
                revision = ObjectRevisionCodec.decode(wire.getOriginalRevision());
            }
            this.wire = wire;
        }

        public boolean empty() { return wire.getEmpty(); }
        public String executionId() { return wire.getAttempt().getQueryOrJobId(); }
        public String taskId() { return wire.getAttempt().getTaskId(); }
        public String sourceProvider() { return wire.getSourceProvider(); }
        public String sourceIncarnation() { return wire.getSourceIncarnation(); }
        public byte[] encoded() { return wire.toByteArray(); }
        public RealtimeEventStageReceipt wire() { return wire; }
        public Fragment original() { return java.util.Objects.requireNonNull(original, "Actual staged object"); }
        public ExactObjectRevision revision() { return java.util.Objects.requireNonNull(revision, "Provider version"); }

        /** The persisted prepared cohort must prove successful drain of the exact originally admitted Worker. */
        public void requirePrepared(byte[] sealBytes, byte[] compactReceipt, String attemptSha256,
                PhysicalWriteIssuance inventory) {
            try {
                var seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.parseFrom(sealBytes);
                var report = org.pangrova.protocol.v2.TaskReport.parseFrom(compactReceipt);
                if (!seal.getAttempt().equals(wire.getAttempt())
                        || !seal.getCanonicalRequestChecksum().getDigest().equals(wire.getCanonicalRequestSha256())
                        || !Sha256Digests.equalSha256(
                                Sha256Digests.sha256Hex(wire.getAttempt().toByteArray()), attemptSha256)
                        || report.getState() != org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED
                        || report.getReportOrigin()
                            != org.pangrova.protocol.v2.TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED
                        || report.getExecutionDrainState()
                            != org.pangrova.protocol.v2.ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED
                        || report.hasError() || !report.getAttempt().equals(wire.getAttempt())
                        || !CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(report).equals(report)) {
                    throw new IllegalArgumentException("Original successful event stage lacks its exact joined task");
                }
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new IllegalArgumentException("Invalid original retained event task evidence", malformed);
            }
            var extent = inventory.realtimeEventExtent();
            if (extent == null || !inventory.writeId().equals(wire.getAllocationId())
                    || !inventory.generation().equals(
                            HexFormat.of().formatHex(wire.getCanonicalRequestSha256().toByteArray()))
                    || !extent.sourceProvider().equals(sourceProvider())
                    || !extent.sourceIncarnation().equals(sourceIncarnation())) {
                throw new IllegalArgumentException("Original event stage differs from its durable physical issuance");
            }
            if (!empty() && (revision.sizeBytes() <= 0 || revision.sizeBytes() > MAX_FRAGMENT_BYTES
                    || revision.sizeBytes() > extent.maximumBytes()
                    || !inventory.objectLocation().endsWith(
                            "/_pangrova/realtime-staging/" + wire.getAllocationId()
                                + "/attempt-" + inventory.generation())
                    || !original.relativePath().endsWith("/fragment-" + original.contentSha256() + ".arrow")
                    || extent.ranges().stream().noneMatch(interval -> interval.topic().equals(original.topic())
                        && interval.partition() == original.partition() && interval.start() <= original.firstOffset()
                        && interval.end() >= original.lastOffsetExclusive()))) {
                throw new IllegalArgumentException("Original event stage differs from its durable admitted range");
            }
        }
    }

    /** Positive source envelope counts remain the sole row membership of the original publication. */
    public static void requireCompletePublication(List<PublicationStage> stages, CdcCommitEventTimeEvidence observed) {
        var byRange = new HashMap<OffsetRange, List<RealtimeEventStageReceipt>>();
        for (var stage : stages) {
            if (!stage.empty()) {
                var wire = stage.wire();
                var range = observed.ranges().stream().map(CdcCommitEventTimeEvidence.RangeEvidence::range)
                        .filter(value -> contains(value, wire)).findFirst().orElseThrow();
                byRange.computeIfAbsent(range, ignored -> new ArrayList<>()).add(wire);
            }
        }
        for (var range : observed.ranges()) {
            requireInterval(range, byRange.getOrDefault(range.range(), List.of()));
        }
    }

    /**
     * Joins the complete successful original source observation to the actual immutable stage receipts.
     * A decoded source record is never split across Arrow fragments. Control records may leave gaps in offsets,
     * but every decoded envelope must appear exactly once in its original admitted interval.
     */
    public static List<RealtimeEventStageReceipt> requireCompletedTask(TaskRequest request,
            List<byte[]> fragments, CdcCommitEventTimeEvidence evidence) {
        var admitted = request.getCdcIngest();
        requireEvidenceRanges(admitted, evidence);
        if (fragments == null || fragments.isEmpty()) {
            throw new IllegalArgumentException("Completed event task has no typed stage result");
        }
        var receipts = new ArrayList<RealtimeEventStageReceipt>();
        var paths = new HashSet<String>();
        var byRange = new HashMap<OffsetRange, List<RealtimeEventStageReceipt>>();
        long totalBytes = 0;
        for (byte[] bytes : fragments) {
            var receipt = decode(bytes);
            var original = receipt.toBuilder().clearOriginalRevision().build();
            requireTemplate(request, original);
            if (receipt.getEmpty()) {
                if (receipt.hasOriginalRevision() || fragments.size() != 1) {
                    throw new IllegalArgumentException("Event task must report exactly one empty stage result");
                }
            } else {
                var revision = ObjectRevisionCodec.decode(receipt.getOriginalRevision());
                if (!receipt.hasOriginalRevision() || !completed(request, original, revision).equals(receipt)
                        || !paths.add(receipt.getRelativePath())) {
                    throw new IllegalArgumentException("Event task stage result differs from its immutable object");
                }
                totalBytes = Math.addExact(totalBytes, revision.sizeBytes());
                var range = evidence.ranges().stream().map(CdcCommitEventTimeEvidence.RangeEvidence::range)
                        .filter(value -> contains(value, receipt)).findFirst().orElseThrow();
                byRange.computeIfAbsent(range, ignored -> new ArrayList<>()).add(receipt);
            }
            receipts.add(receipt);
        }
        if (totalBytes > Math.min(request.getResourceGrant().getObjectStoreReadBytes(),
                request.getResourceGrant().getObjectStoreWriteBytes())) {
            throw new IllegalArgumentException("Completed event staging exceeds its original object budget");
        }
        for (var observed : evidence.ranges()) {
            requireInterval(observed, byRange.getOrDefault(observed.range(), List.of()));
        }
        return List.copyOf(receipts);
    }

    private static void requireEvidenceRanges(org.pangrova.protocol.v2.CdcIngestBinding admitted,
            CdcCommitEventTimeEvidence evidence) {
        var ranges = admitted.getRangesList().stream().map(range -> new OffsetRange(range.getTopic(),
                range.getPartition(), range.getStartOffset(), range.getEndOffset())).toList();
        if (!admitted.getFormatId().equals(evidence.sourceFormat())
                || ranges.size() != evidence.ranges().size()
                || !new HashSet<>(ranges).equals(new HashSet<>(evidence.ranges().stream()
                        .map(CdcCommitEventTimeEvidence.RangeEvidence::range).toList()))) {
            throw new IllegalArgumentException("Completed event evidence differs from its original admitted ranges");
        }
    }

    private static boolean contains(OffsetRange range, RealtimeEventStageReceipt receipt) {
        return range.topic().equals(receipt.getTopic()) && range.partition() == receipt.getPartition()
                && range.startOffset() <= receipt.getFirstOffset()
                && range.endOffset() >= receipt.getLastOffsetExclusive();
    }

    private static void requireInterval(CdcCommitEventTimeEvidence.RangeEvidence evidence,
            List<RealtimeEventStageReceipt> receipts) {
        long rows = 0;
        long last = evidence.range().startOffset();
        ByteString shard = null;
        for (var receipt : receipts.stream()
                .sorted(Comparator.comparingLong(RealtimeEventStageReceipt::getFirstOffset)).toList()) {
            if (receipt.getFirstOffset() < last || (shard != null && !shard.equals(receipt.getShardId()))) {
                throw new IllegalArgumentException("Event fragments overlap or differ in original source shard");
            }
            last = receipt.getLastOffsetExclusive();
            shard = receipt.getShardId();
            rows = Math.addExact(rows, receipt.getRows());
        }
        if (rows != evidence.decodedEnvelopes()) {
            throw new IllegalArgumentException("Event stage rows differ from complete source observation");
        }
    }

    /** Decodes only the canonical compact fragment written by the original Worker. */
    public static RealtimeEventStageReceipt decode(byte[] bytes) {
        try {
            var receipt = RealtimeEventStageReceipt.parseFrom(bytes);
            if (!java.util.Arrays.equals(bytes, receipt.toByteArray())) {
                throw new IllegalArgumentException("Noncanonical event stage receipt");
            }
            return receipt;
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed event stage receipt", malformed);
        }
    }

}
