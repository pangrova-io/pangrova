package org.pangrova.coordinator.streaming;

import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence.RangeEvidence;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.cdc.CdcRangeAllocator;
import org.pangrova.streaming.cdc.CdcTaskRange;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Plans canonical CDC tasks from committed source offsets and current log ends.
 *
 * <p>The planner never mutates the offset store and never dispatches a task.
 * Its emitted end-offset map is the exact acknowledgement boundary the caller
 * may publish only after the connector commit is durable.</p>
 */
public final class CdcTaskPlanner {

    private CdcTaskPlanner() {}

    /** Builds tasks for one stream without committing offsets or publishing data. */
    public static CdcTaskPlan plan(
            StreamState stream,
            SourceOffsets source,
            CdcWriteAuthority.CdcWritePlan writePlan,
            Map<TopicPartitionOffset, Long> committedOffsets,
            long maxRecordsPerRange,
            long maxOffsetsPerPartitionPerBatch,
            int rangesPerTask,
            TaskAttemptId baseAttempt,
            SecurityContext security,
            StageResourceGrant baseGrant,
            long deadlineEpochMs,
            String targetTableUuid,
            long baseSnapshotId) {
        Objects.requireNonNull(stream, "stream");
        Objects.requireNonNull(source, "source");
        var inventory = source.inventory();
        var physicalSource = inventory.physicalSource();
        if (!physicalSource.provider().equals(stream.sourceProvider())) {
            throw new IllegalStateException("CDC observed source differs from its configured provider");
        }
        Objects.requireNonNull(writePlan, "writePlan");
        Objects.requireNonNull(baseAttempt, "baseAttempt");
        Objects.requireNonNull(security, "security");
        if (maxOffsetsPerPartitionPerBatch <= 0) {
            throw new IllegalArgumentException("CDC batch offset bound must be positive");
        }
        var observedEnds = source.endOffsets();
        long batchLimit = Math.min(maxOffsetsPerPartitionPerBatch, stream.batchOffsetsPerPartition());
        if (writePlan.outputHandle().requiresSingleCdcRange()) {
            if (observedEnds.size() != 1) {
                throw new UnsupportedOperationException("CDC mutation target requires a single source partition");
            }
            batchLimit = Math.min(maxRecordsPerRange, batchLimit);
        }
        source.requireCompleteCheckpoint(committedOffsets);
        Map<TopicPartitionOffset, Long> starts = new HashMap<>();
        Map<TopicPartitionOffset, Long> admittedEnds = new HashMap<>();
        for (var observed : observedEnds.entrySet()) {
            TopicPartitionOffset partition = observed.getKey();
            long start = committedOffsets.get(partition);
            long logEnd = observed.getValue();
            if (logEnd > start) {
                starts.put(partition, start);
                admittedEnds.put(partition, start + Math.min(logEnd - start, batchLimit));
            }
        }
        CdcRangeAllocator allocator = new CdcRangeAllocator(starts, admittedEnds, maxRecordsPerRange);
        List<List<CdcTaskRange>> grouped = allocator.tasks(rangesPerTask);
        List<TaskRequest> tasks = new ArrayList<>(grouped.size());
        for (int index = 0; index < grouped.size(); index++) {
            TaskAttemptId attempt = baseAttempt.toBuilder()
                    .setTaskId(baseAttempt.getTaskId() + "-" + index)
                    .setPartitionId(index)
                    .build();
            StageResourceGrant grant = baseGrant.toBuilder()
                    .setGrantId(baseGrant.getGrantId() + "-" + index)
                    .build();
            tasks.add(CdcTaskBindingFactory.create(attempt, security, grant,
                    deadlineEpochMs, stream, physicalSource, writePlan, grouped.get(index),
                    targetTableUuid, baseSnapshotId));
        }
        return new CdcTaskPlan(stream, tasks, starts, admittedEnds, inventory);
    }

    /** One positive immutable provider observation; numeric ends are derived, never a second authority. */
    public record SourceOffsets(CdcSourceInventory inventory) {
        public SourceOffsets {
            Objects.requireNonNull(inventory, "inventory");
        }

        /** The actual provider supplies its positive physical identity and complete current bounds. */
        public static SourceOffsets observe(CdcSourceReader reader) {
            return new SourceOffsets(reader.exactInventory().orElseThrow(() ->
                    new IllegalStateException("CDC exact physical source observation is unavailable")));
        }

        /** Derives the current exclusive end offsets from this complete source observation. */
        public Map<TopicPartitionOffset, Long> endOffsets() {
            var offsets = new HashMap<TopicPartitionOffset, Long>();
            for (var extent : inventory.partitions()) {
                offsets.put(new TopicPartitionOffset(extent.topic(), extent.partition()), extent.endOffset());
            }
            return Map.copyOf(offsets);
        }

        /** No existing checkpoint partition may disappear from the provider's full source view. */
        public Set<TopicPartitionOffset> uninitialized(Map<TopicPartitionOffset, Long> checkpoint) {
            var keys = endOffsets().keySet();
            if (!keys.containsAll(checkpoint.keySet())) {
                throw new IllegalStateException("CDC source inventory lost a durable checkpoint partition");
            }
            var missing = new java.util.HashSet<>(keys);
            missing.removeAll(checkpoint.keySet());
            return Set.copyOf(missing);
        }

        /** Initial positioning must not cross a physical source change or a partition membership change. */
        public boolean sameMembership(SourceOffsets other) {
            return other != null && inventory.sameMembership(other.inventory());
        }

        /** One complete, valid durable next-offset vector is mandatory for both planning and idle decisions. */
        public boolean isIdle(Map<TopicPartitionOffset, Long> checkpoint) {
            requireCompleteCheckpoint(checkpoint);
            return endOffsets().equals(checkpoint);
        }

        /** Requires every observed partition, with no prior partition lost or position outside the log. */
        public void requireCompleteCheckpoint(Map<TopicPartitionOffset, Long> checkpoint) {
            if (!uninitialized(checkpoint).isEmpty()) {
                throw new IllegalStateException("CDC source has an uninitialized durable checkpoint partition");
            }
            for (var extent : inventory.partitions()) {
                var key = new TopicPartitionOffset(extent.topic(), extent.partition());
                long start = checkpoint.get(key);
                if (start < 0 || extent.endOffset() < start) {
                    throw new IllegalArgumentException("Invalid CDC source interval for " + key);
                }
                if (start < extent.beginOffset()) {
                    throw new IllegalArgumentException("CDC checkpoint history has expired for " + key);
                }
            }
        }
    }

    /** One immutable task plan and its exact durable checkpoint, derived from the same task intervals. */
    public static final class CdcTaskPlan {
        private final List<TaskRequest> tasks;
        private final Map<TopicPartitionOffset, Long> endOffsets;
        private final String tenantId;
        private final String sourceFormat;
        private final long streamEpoch;
        private final CdcSourceCommitIdentity source;
        private final CdcSourceInventory exactInventory;

        private CdcTaskPlan(StreamState stream, List<TaskRequest> tasks,
                Map<TopicPartitionOffset, Long> starts, Map<TopicPartitionOffset, Long> admittedEnds,
                CdcSourceInventory exactInventory) {
            this.tasks = List.copyOf(tasks);
            this.tenantId = stream.tenantId();
            this.sourceFormat = stream.sourceFormat();
            this.exactInventory = Objects.requireNonNull(exactInventory, "exactInventory");
            this.streamEpoch = stream.epoch();
            if (tasks.isEmpty()) {
                if (!starts.isEmpty() || !admittedEnds.isEmpty()) {
                    throw new IllegalStateException("Empty CDC plan does not cover its admitted intervals");
                }
                this.source = null;
                this.endOffsets = Map.of();
            } else {
                this.source = sourceFromTasks(stream, this.tasks, exactInventory.physicalSource());
                this.endOffsets = Map.copyOf(exactCoverage(source, starts, admittedEnds));
            }
        }

        public List<TaskRequest> tasks() { return tasks; }
        public Map<TopicPartitionOffset, Long> endOffsets() { return endOffsets; }

        /** The checkpoint ID is stable across maintenance-owner revisions; neither is inferred from the other. */
        public CdcSourceCommitIdentity sourceIdentity(StreamState stream) {
            if (source == null) throw new IllegalStateException("Empty CDC plan has no durable checkpoint");
            if (!tenantId.equals(stream.tenantId()) || streamEpoch != stream.epoch()
                    || !sourceFormat.equals(stream.sourceFormat())
                    || !source.streamId().equals(stream.streamName())
                    || !source.sourceEpoch().equals(stream.checkpointId())) {
                throw new IllegalStateException("CDC plan belongs to a different stream revision");
            }
            return source;
        }

        /** Bind only the actual complete staged range observations to the original admitted intervals. */
        public CdcSourceCommitIdentity sourceWithEventTime(
                StreamState stream, List<RangeEvidence> observed, Optional<CdcWatermarkPolicy> enrollment,
                CdcSourceInventory afterStaging) {
            var admitted = sourceIdentity(stream);
            requirePostStaging(afterStaging);
            var evidence = new CdcCommitEventTimeEvidence(stream.sourceFormat(), observed);
            var policy = qualifiedPolicy(stream, admitted, enrollment, afterStaging);
            return new CdcSourceCommitIdentity(admitted.streamId(), admitted.sourceEpoch(), admitted.ranges(),
                    Optional.of(evidence), policy, admitted.physicalSource());
        }

        private Optional<CdcWatermarkPolicy> qualifiedPolicy(StreamState stream, CdcSourceCommitIdentity admitted,
                Optional<CdcWatermarkPolicy> enrollment, CdcSourceInventory afterStaging) {
            if (enrollment.isEmpty()) {
                return Optional.empty();
            }
            var before = exactInventory;
            var after = afterStaging;
            if (!before.provider().equals(stream.sourceProvider()) || !before.sameMembership(after)
                    || !covers(before, admitted) || !covers(after, admitted)) {
                return Optional.empty();
            }
            var enrolled = enrollment.orElseThrow();
            if (!enrolled.inventory().physicalSource().equals(before.physicalSource())) {
                return Optional.empty();
            }
            return Optional.of(new CdcWatermarkPolicy(enrolled.policyId(), enrolled.allowedLateness(), before));
        }

        private static boolean covers(CdcSourceInventory inventory, CdcSourceCommitIdentity source) {
            return source.ranges().stream().allMatch(range -> inventory.containsRange(
                    range.topic(), range.partition(), range.startOffset(), range.endOffset()));
        }

        /** Positive source identity and all original admitted bounds must still be observed. */
        public void requirePostStaging(CdcSourceInventory observed) {
            Objects.requireNonNull(observed, "observed");
            if (source == null || !observed.physicalSource().equals(exactInventory.physicalSource())
                    || !covers(observed, source)) {
                throw new IllegalStateException("CDC staged ranges no longer have their admitted physical source");
            }
        }

        /** Verify publication matches the original admitted plan; only its durable receipt can advance offsets. */
        public void requireCommittedSource(CdcSourceCommitIdentity committed) {
            if (source == null || committed == null || !source.streamId().equals(committed.streamId())
                    || !source.sourceEpoch().equals(committed.sourceEpoch())
                    || !source.ranges().equals(committed.ranges())
                    || !source.physicalSource().equals(committed.physicalSource())
                    || committed.eventTimeEvidence().filter(evidence ->
                            !sourceFormat.equals(evidence.sourceFormat())).isPresent()
                    || committed.watermarkPolicy().filter(policy ->
                            !exactInventory.equals(policy.inventory()))
                            .isPresent()) {
                throw new IllegalStateException("CDC publication source differs from its admitted plan");
            }
        }

        private static CdcSourceCommitIdentity sourceFromTasks(StreamState stream, List<TaskRequest> tasks,
                CdcSourceIncarnation physicalSource) {
            List<CdcSourceCommitIdentity.OffsetRange> ranges = new ArrayList<>();
            for (TaskRequest task : tasks) {
                if (!task.hasCdcIngest()) {
                    throw new IllegalStateException("CDC task has no admitted source intervals");
                }
                var ingest = task.getCdcIngest();
                if (!ingest.getStreamId().equals(stream.streamName())
                        || !ingest.getTenantId().equals(stream.tenantId())
                        || !ingest.getSourceOwnershipEpoch().equals(String.valueOf(stream.epoch()))
                        || !ingest.getSourceProvider().equals(physicalSource.provider())
                        || !ingest.getSourceIncarnation().equals(physicalSource.incarnation())
                        || !ingest.getFormatId().equals(stream.sourceFormat()) || ingest.getRangesCount() == 0) {
                    throw new IllegalStateException("CDC task belongs to a different stream revision or source");
                }
                for (var range : ingest.getRangesList()) {
                    ranges.add(new CdcSourceCommitIdentity.OffsetRange(range.getTopic(), range.getPartition(),
                            range.getStartOffset(), range.getEndOffset()));
                }
            }
            return new CdcSourceCommitIdentity(stream.streamName(), stream.checkpointId(), ranges,
                    Optional.empty(), Optional.empty(), Optional.of(physicalSource));
        }

        private static Map<TopicPartitionOffset, Long> exactCoverage(CdcSourceCommitIdentity source,
                Map<TopicPartitionOffset, Long> starts, Map<TopicPartitionOffset, Long> admittedEnds) {
            Map<TopicPartitionOffset, Long> covered = new HashMap<>(starts);
            // The intervals must be contiguous even though the source log's visible records may be sparse.
            for (var range : source.ranges()) {
                var partition = new TopicPartitionOffset(range.topic(), range.partition());
                if (!Objects.equals(covered.get(partition), range.startOffset())) {
                    throw new IllegalStateException(
                            "CDC task intervals do not cover the admitted starts: " + partition);
                }
                covered.put(partition, range.endOffset());
            }
            if (!covered.equals(admittedEnds)) {
                throw new IllegalStateException("CDC task intervals do not cover the admitted ends");
            }
            return covered;
        }
    }
}
