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

    /**
     * Bounds one publication's staged task metadata independently of the per-partition offset policy.
     * Each task keeps its existing resource grant and per-task range limit. Eight tasks is a
     * conservative maximum for one commit; it is not an asserted throughput optimum.
     */
    public record BatchWindow(int maxTasks, Optional<TopicPartitionOffset> startAfter, long maintenanceTerm) {
        public BatchWindow(int maxTasks, Optional<TopicPartitionOffset> startAfter) {
            this(maxTasks, startAfter, 0);
        }

        private static final int MAX_TASKS_PER_PUBLICATION =
                org.pangrova.persistence.query.api.commit.CdcPreparedExecution.MAX_TASKS;

        public BatchWindow {
            if (maintenanceTerm < 0) throw new IllegalArgumentException("Invalid maintenance term");
            if (maxTasks <= 0 || maxTasks > MAX_TASKS_PER_PUBLICATION) {
                throw new IllegalArgumentException("CDC publication task budget must be between 1 and 8");
            }
            Objects.requireNonNull(startAfter, "CDC publication continuation");
        }

        /**
         * The standard bounded window, optionally starting after the last successfully published partition.
         * @param startAfter advisory scheduling position
         * @return bounded window
         */
        public static BatchWindow startingAfter(Optional<TopicPartitionOffset> startAfter) {
            return new BatchWindow(MAX_TASKS_PER_PUBLICATION, startAfter);
        }
    }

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
        return plan(stream, source, writePlan, committedOffsets, maxRecordsPerRange,
                maxOffsetsPerPartitionPerBatch, rangesPerTask, BatchWindow.startingAfter(Optional.empty()),
                baseAttempt, security, baseGrant, deadlineEpochMs, targetTableUuid, baseSnapshotId);
    }

    /** Builds one bounded publication from the original complete checkpoint and an advisory scheduling position. */
    public static CdcTaskPlan plan(
            StreamState stream,
            SourceOffsets source,
            CdcWriteAuthority.CdcWritePlan writePlan,
            Map<TopicPartitionOffset, Long> committedOffsets,
            long maxRecordsPerRange,
            long maxOffsetsPerPartitionPerBatch,
            int rangesPerTask,
            BatchWindow window,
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
        Objects.requireNonNull(window, "window");
        if (maxOffsetsPerPartitionPerBatch <= 0 || maxRecordsPerRange <= 0 || rangesPerTask <= 0) {
            throw new IllegalArgumentException("CDC batch offset and range bounds must be positive");
        }
        int remainingRanges = Math.multiplyExact(window.maxTasks(), rangesPerTask);
        var partitions = inventory.partitions();
        long batchLimit = Math.min(maxOffsetsPerPartitionPerBatch, stream.batchOffsetsPerPartition());
        if (writePlan.outputHandle().requiresSingleCdcRange()) {
            if (partitions.size() != 1) {
                throw new UnsupportedOperationException("CDC mutation target requires a single source partition");
            }
            batchLimit = Math.min(maxRecordsPerRange, batchLimit);
        }
        var admitted = planRanges(source, committedOffsets, batchLimit, maxRecordsPerRange,
                remainingRanges, rangesPerTask, window.startAfter());
        List<List<CdcTaskRange>> grouped = admitted.groups();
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
        if (tasks.size() > window.maxTasks()) {
            throw new IllegalStateException("CDC plan exceeded its admitted task window");
        }
        return new CdcTaskPlan(stream, tasks, admitted.starts(), admitted.ends(), inventory,
                admitted.lastSelected(), window.maintenanceTerm());
    }

    /**
     * Ordinary bounded source data ranges; choosing a window does not advance a checkpoint,
     * reserve execution resources or grant any right to dispatch the resulting ranges.
     */
    public static RangeWindow planRanges(SourceOffsets source, Map<TopicPartitionOffset, Long> committedOffsets,
            long batchLimit, long maxRecordsPerRange, int maxRanges, int rangesPerTask,
            Optional<TopicPartitionOffset> startAfter) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(startAfter, "startAfter");
        if (batchLimit <= 0 || maxRecordsPerRange <= 0 || maxRanges <= 0 || rangesPerTask <= 0) {
            throw new IllegalArgumentException("CDC batch offset and range bounds must be positive");
        }
        source.requireCompleteCheckpoint(committedOffsets);
        var selected = selectWindow(source.inventory().partitions(), committedOffsets,
                batchLimit, maxRecordsPerRange, maxRanges, startAfter);
        CdcRangeAllocator allocator = new CdcRangeAllocator(selected.starts(), selected.ends(), maxRecordsPerRange);
        return new RangeWindow(selected.starts(), selected.ends(), allocator.tasks(rangesPerTask),
                selected.lastSelected());
    }

    public record RangeWindow(Map<TopicPartitionOffset, Long> starts, Map<TopicPartitionOffset, Long> ends,
            List<List<CdcTaskRange>> groups, Optional<TopicPartitionOffset> lastSelected) {
        public RangeWindow {
            starts = Map.copyOf(starts);
            ends = Map.copyOf(ends);
            groups = groups.stream().map(List::copyOf).toList();
        }
    }

    private record AdmittedWindow(Map<TopicPartitionOffset, Long> starts, Map<TopicPartitionOffset, Long> ends,
            Optional<TopicPartitionOffset> lastSelected) {
        AdmittedWindow {
            starts = Map.copyOf(starts);
            ends = Map.copyOf(ends);
        }
    }

    private static AdmittedWindow selectWindow(List<CdcSourceInventory.PartitionExtent> partitions,
            Map<TopicPartitionOffset, Long> committedOffsets, long batchLimit, long maxRecordsPerRange,
            int remainingRanges, Optional<TopicPartitionOffset> startAfter) {
        Map<TopicPartitionOffset, Long> starts = new HashMap<>();
        Map<TopicPartitionOffset, Long> admittedEnds = new HashMap<>();
        Optional<TopicPartitionOffset> lastSelected = Optional.empty();
        int partitionIndex = firstAfter(partitions, startAfter);
        for (int visited = 0; visited < partitions.size() && remainingRanges > 0; visited++) {
            var extent = partitions.get(partitionIndex);
            partitionIndex = partitionIndex + 1 == partitions.size() ? 0 : partitionIndex + 1;
            var partition = new TopicPartitionOffset(extent.topic(), extent.partition());
            long start = committedOffsets.get(partition);
            long width = Math.min(extent.endOffset() - start, batchLimit);
            if (width == 0) {
                continue;
            }
            // Count actual contiguous range descriptors, not a proxy for records or partitions.
            // A partial final partition still begins at its original durable offset.
            long ranges = 1L + (width - 1L) / maxRecordsPerRange;
            if (ranges > remainingRanges) {
                // The product is strictly below width in this branch.
                width = Math.multiplyExact(maxRecordsPerRange, (long) remainingRanges);
                ranges = remainingRanges;
            }
            starts.put(partition, start);
            admittedEnds.put(partition, start + width);
            remainingRanges -= Math.toIntExact(ranges);
            lastSelected = Optional.of(partition);
        }
        return new AdmittedWindow(starts, admittedEnds, lastSelected);
    }

    private static int firstAfter(List<CdcSourceInventory.PartitionExtent> partitions,
            Optional<TopicPartitionOffset> startAfter) {
        if (startAfter.isEmpty()) {
            return 0;
        }
        var cursor = startAfter.orElseThrow();
        int low = 0;
        int high = partitions.size();
        // Same canonical topic/partition order as CdcSourceInventory and CdcRangeAllocator.
        while (low < high) {
            int middle = low + (high - low) / 2;
            var extent = partitions.get(middle);
            int topic = extent.topic().compareTo(cursor.topic());
            boolean beforeOrEqual = topic < 0 || (topic == 0 && extent.partition() <= cursor.partition());
            if (beforeOrEqual) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        return low == partitions.size() ? 0 : low;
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

        /**
         * Starts a cyclic bounded window at the oldest pending partition in the
         * checkpoint owner's durable advancement order. This is only placement:
         * physical source extents and the frozen committed-offset map remain
         * the complete sole source of admissible ranges.
         */
        public Optional<TopicPartitionOffset> startAfterOldestPending(
                Map<TopicPartitionOffset, Long> committed, List<TopicPartitionOffset> advanceOrder) {
            requireCompleteCheckpoint(committed);
            var partitions = inventory.partitions();
            Map<TopicPartitionOffset, Integer> byKey = new HashMap<>();
            for (int i = 0; i < partitions.size(); i++) {
                var extent = partitions.get(i);
                byKey.put(new TopicPartitionOffset(extent.topic(), extent.partition()), i);
            }
            for (var key : Objects.requireNonNull(advanceOrder, "advance order")) {
                var index = byKey.get(key);
                if (index == null || committed.get(key) >= partitions.get(index).endOffset()) {
                    continue;
                }
                // Existing windows accept the preceding canonical partition.
                // Selecting the first key in the cycle needs the final predecessor.
                var previous = partitions.get(index == 0 ? partitions.size() - 1 : index - 1);
                return Optional.of(new TopicPartitionOffset(previous.topic(), previous.partition()));
            }
            return Optional.empty();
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
        private final Optional<CdcSourceCommitIdentity.PublicationFence> publicationFence;
        private final CdcSourceCommitIdentity source;
        private final CdcSourceInventory exactInventory;
        private final Optional<TopicPartitionOffset> nextStartAfter;

        private CdcTaskPlan(StreamState stream, List<TaskRequest> tasks,
                Map<TopicPartitionOffset, Long> starts, Map<TopicPartitionOffset, Long> admittedEnds,
                CdcSourceInventory exactInventory, Optional<TopicPartitionOffset> nextStartAfter,
                long maintenanceTerm) {
            this.publicationFence = maintenanceTerm == 0 ? Optional.empty()
                    : Optional.of(new CdcSourceCommitIdentity.PublicationFence(stream.epoch(), maintenanceTerm));
            this.nextStartAfter = Objects.requireNonNull(nextStartAfter, "window continuation");
            this.tasks = List.copyOf(tasks);
            this.tenantId = stream.tenantId();
            this.sourceFormat = stream.sourceFormat();
            this.exactInventory = Objects.requireNonNull(exactInventory, "exactInventory");
            this.streamEpoch = stream.epoch();
            if (tasks.isEmpty()) {
                if (!starts.isEmpty() || !admittedEnds.isEmpty() || nextStartAfter.isPresent()) {
                    throw new IllegalStateException("Empty CDC plan does not cover its admitted intervals");
                }
                this.source = null;
                this.endOffsets = Map.of();
            } else {
                if (nextStartAfter.filter(starts::containsKey).isEmpty()) {
                    throw new IllegalStateException("CDC window continuation has no admitted partition");
                }
                this.source = sourceFromTasks(stream, this.tasks, exactInventory.physicalSource());
                this.endOffsets = Map.copyOf(exactCoverage(source, starts, admittedEnds));
            }
        }

        public List<TaskRequest> tasks() { return tasks; }
        public Map<TopicPartitionOffset, Long> endOffsets() { return endOffsets; }

        /**
         * Local fairness hint, retained only after the original publication and acknowledgement succeed.
         * @return last admitted partition in the rotation, or empty for an idle plan
         */
        public Optional<TopicPartitionOffset> nextStartAfter() { return nextStartAfter; }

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
                    Optional.of(evidence), policy, admitted.physicalSource(), publicationFence);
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
                    || !publicationFence.equals(committed.fence())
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
