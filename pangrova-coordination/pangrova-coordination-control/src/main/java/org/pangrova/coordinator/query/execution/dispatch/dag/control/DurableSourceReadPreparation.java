package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;

import java.time.Clock;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/** Reopens existing retained metadata only after the original claim has committed, before task issuance. */
@Internal
public final class DurableSourceReadPreparation {
    private final Consumer<GenerationJob> snapshotValidator;
    private final Clock clock;

    public DurableSourceReadPreparation(Consumer<GenerationJob> snapshotValidator, Clock clock) {
        this.snapshotValidator = Objects.requireNonNull(snapshotValidator, "snapshotValidator");
        this.clock = Objects.requireNonNull(clock, "clock");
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
        for (var request : requests) requireNativeReceiptQualification(request);
    }

    private static boolean needsExactManifest(DataSplit split) {
        if (!split.hasFileDetail() || !split.getFileDetail().hasScanPartition()) return false;
        var partition = split.getFileDetail().getScanPartition();
        return partition.hasAcceptedSnapshot()
                && !partition.getAcceptedSnapshot().getExactRevisionScopeSha256().isEmpty();
    }

    private static void requireNativeReceiptQualification(SubmitTaskRequest request) {
        var task = request.taskRequest();
        var retained = task.getSplitsList().stream().filter(DurableSourceReadPreparation::needsExactManifest).toList();
        if (retained.isEmpty()) return;
        try {
            var plan = SubstraitPlanCodec.parse(task.getSubstraitPlan());
            var projection = task.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT
                    ? NativeDatasetReadPlanCodec.physicalExportProjection(plan, task.getOperatorBindingsList())
                    : NativeDatasetReadPlanCodec.physicalProjection(plan);
            retained.forEach(projection::requireSplit);
        } catch (com.google.protobuf.InvalidProtocolBufferException | IllegalArgumentException invalid) {
            throw new GenerationSourceUnqualifiedException(
                    "Retained export lacks its exact source projection", invalid);
        }
        // Exact selected receipts are currently qualified only by the independent ordinary READ
        // contract. Keep that contract intact; no path-only fallback and no rejected Worker
        // issuance while the materialized Native reader is not independently qualified.
        throw new GenerationSourceUnqualifiedException("Exact retained materialization Native reader is not qualified");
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
