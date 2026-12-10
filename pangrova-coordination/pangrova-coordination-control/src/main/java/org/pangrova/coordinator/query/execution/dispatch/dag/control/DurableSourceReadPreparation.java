package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.exception.GenerationSourceUnsupportedException;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/** Reopens existing retained metadata only after the original claim has committed, before task issuance. */
@Internal
public final class DurableSourceReadPreparation {
    private final Consumer<GenerationJob> snapshotValidator;
    private final Clock clock;
    private final CandidatePlanner receiptPlanner;

    /** Exact metadata only, not the independent Native task admission. */
    @FunctionalInterface
    public interface CandidatePlanner {
        List<DataSplit> plan(GenerationJob job, List<ReadCandidate> candidates);
    }

    /** A bound stage projection and the original immutable scan, within its actual attempt deadline. */
    public record ReadCandidate(DataSplit split, NativeDatasetReadPlanCodec.PhysicalProjection projection,
            long deadline) {
        public ReadCandidate {
            split = DataSplit.newBuilder(Objects.requireNonNull(split, "split")).build();
            Objects.requireNonNull(projection, "projection");
            if (deadline <= 0) throw new IllegalArgumentException("Missing original task deadline");
        }

        @Override public DataSplit split() { return DataSplit.newBuilder(split).build(); }
    }

    public DurableSourceReadPreparation(Consumer<GenerationJob> snapshotValidator, Clock clock,
            CandidatePlanner receiptPlanner) {
        this.snapshotValidator = Objects.requireNonNull(snapshotValidator, "snapshotValidator");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.receiptPlanner = Objects.requireNonNull(receiptPlanner, "receiptPlanner");
    }

    /** The original bounded task deadline is not renewed during metadata preparation. */
    public void revalidate(GenerationJob job, List<SubmitTaskRequest> requests) {
        if (!GenerationOutputTypeIds.TABULAR_EXPORT.equals(job.artifactType())
                || job.dependencySet().tabularInputs().isEmpty()
                || requests.stream().noneMatch(request -> request.taskRequest().getSplitsCount() != 0)) {
            return;
        }
        requireCurrentDeadlines(requests);
        // The existing lifecycle rechecks the original retained source vector,
        // exact catalog deployment and current deferred authorization. One check
        // serves all newly claimed partitions in this same bounded window.
        snapshotValidator.accept(job);
        requireCurrentDeadlines(requests);
        var candidates = new ArrayList<ReadCandidate>();
        for (var request : requests) collectReceiptCandidates(request, candidates);
        if (candidates.isEmpty()) return;
        var selected = receiptPlanner.plan(job, List.copyOf(candidates));
        requireOriginalSelections(candidates, selected);
        requireCurrentDeadlines(requests);
        // The cohort above is proven intact, so the remaining obstacle is structural: the ordinary
        // Native reader gate is unchanged and metadata evidence alone cannot admit a materialized
        // exact-read reader for a background export attempt. Retrying re-runs this remote planning and
        // reaches the same verdict, so the condition is terminal for the job, not a deferred claim.
        throw new GenerationSourceUnsupportedException("Durable export of exact retained receipts has no"
                + " qualified Native materialized reader; the job cannot dispatch until one is admitted");
    }

    private static boolean needsExactManifest(DataSplit split) {
        if (!split.hasFileDetail() || !split.getFileDetail().hasScanPartition()) return false;
        var partition = split.getFileDetail().getScanPartition();
        return partition.hasAcceptedSnapshot()
                && !partition.getAcceptedSnapshot().getExactRevisionScopeSha256().isEmpty();
    }

    private static void collectReceiptCandidates(SubmitTaskRequest request, List<ReadCandidate> candidates) {
        var task = request.taskRequest();
        var retained = task.getSplitsList().stream().filter(DurableSourceReadPreparation::needsExactManifest).toList();
        if (retained.isEmpty()) return;
        try {
            var plan = SubstraitPlanCodec.parse(task.getSubstraitPlan());
            var projection = task.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT
                    ? NativeDatasetReadPlanCodec.physicalExportProjection(plan, task.getOperatorBindingsList())
                    : NativeDatasetReadPlanCodec.physicalProjection(plan);
            for (var split : retained) {
                projection.requireSplit(split);
                candidates.add(new ReadCandidate(split, projection, task.getDeadlineEpochMs()));
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException | IllegalArgumentException invalid) {
            throw new GenerationSourceUnqualifiedException(
                    "Retained export lacks its exact source projection", invalid);
        }
    }

    static void requireOriginalSelections(List<ReadCandidate> candidates, List<DataSplit> selected) {
        if (candidates.size() != selected.size()) {
            throw new IllegalArgumentException("Retained materialization receipt cohort changed");
        }
        for (int i = 0; i < candidates.size(); i++) {
            var original = candidates.get(i).split();
            var actual = selected.get(i);
            var detail = actual.getFileDetail();
            var partition = detail.getScanPartition();
            if (!partition.hasExactReadReceipts()
                    || !actual.toBuilder().setFileDetail(detail.toBuilder().setScanPartition(
                            partition.toBuilder().clearExactReadReceipts())).build().equals(original)
                    || !candidates.get(i).projection().requireSplit(original)
                            .equals(partition.getExactReadReceipts().getPhysicalProjectionList())) {
                throw new IllegalArgumentException("Retained materialization receipt differs from its original scan");
            }
            NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition);
        }
    }

    private void requireCurrentDeadlines(List<SubmitTaskRequest> requests) {
        long now = clock.millis();
        for (var request : requests) {
            if (request.taskRequest().getDeadlineEpochMs() <= now) {
                throw new IllegalStateException("Retained export deadline expired during metadata preparation");
            }
        }
    }
}
