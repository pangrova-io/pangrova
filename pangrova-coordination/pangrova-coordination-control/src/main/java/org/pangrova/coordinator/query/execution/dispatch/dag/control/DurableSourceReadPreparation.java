package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.exception.GenerationSourceUnsupportedException;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Consumer;

/** Reopens existing retained metadata only after the original claim has committed, before task issuance. */
@Internal
public final class DurableSourceReadPreparation {
    private final Consumer<GenerationJob> snapshotValidator;
    private final Clock clock;
    private final CandidatePlanner receiptPlanner;
    private final Function<GenerationJob, Optional<String>> terminalQualification;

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
        this(snapshotValidator, clock, receiptPlanner, job -> Optional.empty());
    }

    /** Original receipt planning plus independent release qualification, absent by default. */
    public DurableSourceReadPreparation(Consumer<GenerationJob> snapshotValidator, Clock clock,
            CandidatePlanner receiptPlanner, Function<GenerationJob, Optional<String>> terminalQualification) {
        this.terminalQualification = Objects.requireNonNull(terminalQualification, "terminal qualification");
        this.snapshotValidator = Objects.requireNonNull(snapshotValidator, "snapshotValidator");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.receiptPlanner = Objects.requireNonNull(receiptPlanner, "receiptPlanner");
    }

    /** The original bounded task deadline is not renewed during metadata preparation. */
    public List<SubmitTaskRequest> revalidate(GenerationJob job, List<SubmitTaskRequest> requests) {
        if (!GenerationOutputTypeIds.TABULAR_EXPORT.equals(job.artifactType())
                || job.dependencySet().tabularInputs().isEmpty()
                || requests.stream().noneMatch(request -> request.taskRequest().getSplitsCount() != 0)) {
            return requests;
        }
        requireCurrentDeadlines(requests);
        // The existing lifecycle rechecks the original retained source vector,
        // exact catalog deployment and current deferred authorization. One check
        // serves all newly claimed partitions in this same bounded window.
        snapshotValidator.accept(job);
        requireCurrentDeadlines(requests);
        var candidates = new ArrayList<ReadCandidate>();
        for (var request : requests) collectReceiptCandidates(request, candidates);
        if (candidates.isEmpty() && requests.stream().noneMatch(this::requiresTerminalReader)) return requests;
        var selected = candidates.isEmpty() ? List.<DataSplit>of() : receiptPlanner.plan(job, List.copyOf(candidates));
        requireOriginalSelections(candidates, selected);
        requireCurrentDeadlines(requests);
        var qualified = terminalInventory(job);
        if (qualified.isEmpty()) {
            // Preserve the original private metadata-only qualification until the independent release is admitted.
            throw new GenerationSourceUnsupportedException("Durable export of exact retained receipts has no"
                    + " qualified Native materialized reader; the job cannot dispatch until one is admitted");
        }
        var updated = new ArrayList<SubmitTaskRequest>(requests.size());
        int cursor = 0;
        for (var request : requests) {
            if (!requiresTerminalReader(request)) {
                updated.add(request);
                continue;
            }
            var task = request.taskRequest().toBuilder();
            var projection = NativeDatasetReadPlanCodec.terminalExportProjection(request.taskRequest());
            for (int index = 0; index < task.getSplitsCount(); index++) {
                if (needsExactManifest(task.getSplits(index))) task.setSplits(index, selected.get(cursor++));
            }
            var hydrated = task.build();
            NativeDatasetReadPlanCodec.requireTerminalReadBudget(hydrated, projection);
            ExactSourceReadContract.requireTaskReadersSupported(hydrated);
            updated.add(request.withBoundTask(hydrated));
        }
        if (cursor != selected.size() || !qualified.equals(terminalInventory(job))) {
            throw new IllegalStateException("Retained terminal export changed its original qualification cohort");
        }
        requireCurrentDeadlines(updated);
        return List.copyOf(updated);
    }

    /** Resolve the release proof after the original database claim; actual candidate filtering is purely local. */
    public java.util.function.Predicate<CapabilityInventory> workerSupport(GenerationJob job,
            SubmitTaskRequest request) {
        if (!GenerationOutputTypeIds.TABULAR_EXPORT.equals(job.artifactType())
                || job.dependencySet().tabularInputs().isEmpty() || !requiresTerminalReader(request)) {
            return inventory -> true;
        }
        var digest = terminalInventory(job).orElseThrow(() -> new GenerationSourceUnsupportedException(
                "Retained export no longer has its original same-release Native owner"));
        return inventory -> Sha256Digests.matchesSha256(inventory.toByteArray(), digest);
    }

    public boolean requiresTerminalReader(SubmitTaskRequest request) {
        return request.taskRequest().getSplitsList().stream().anyMatch(split -> needsExactManifest(split)
                || ExactSourceReadContract.requiresExactFileReader(split));
    }

    private Optional<String> terminalInventory(GenerationJob job) {
        return terminalQualification.apply(job).filter(Sha256Digests::isSha256Hex);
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
