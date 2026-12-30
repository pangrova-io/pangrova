package org.pangrova.coordinator.query.task.report;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.codec.format.GenerationArtifactReportEvidence;
import org.pangrova.generation.codec.format.TabularOutputCohortContract;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.generation.api.job.GenerationPageLeases;
import org.pangrova.generation.api.page.GenerationPageCompletion;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.rest.task.TaskReportEvidence;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.TaskReport;

import java.time.Clock;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiConsumer;

/** Converts validated canonical reports into durable metadata-only page commits. */
public final class DurableGenerationWorkReportSink implements GenerationWorkReportSink {

    private final GenerationPageLeases store;
    private final Optional<BiConsumer<GenerationJobKey, TaskReportEvidence>> acceptedReport;
    private final Clock clock;
    private final Optional<GenerationStageExecutionStore> stages;

    /** Uses the same persistent page engine for artifact outputs and relational producer winners. */
    public DurableGenerationWorkReportSink(GenerationJobStore store, GenerationStageExecutionStore stages) {
        this(store, stages, Clock.systemUTC());
    }

    DurableGenerationWorkReportSink(GenerationJobStore store, GenerationStageExecutionStore stages, Clock clock) {
        this(store, Optional.of(stages), clock, Optional.empty());
    }

    public DurableGenerationWorkReportSink(GenerationPageLeases store, Optional<GenerationStageExecutionStore> stages,
            Clock clock,
            Optional<BiConsumer<GenerationJobKey, TaskReportEvidence>> acceptedReport) {
        this.acceptedReport = Objects.requireNonNull(acceptedReport, "acceptedReport");
        this.store = Objects.requireNonNull(store, "store must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.stages = Objects.requireNonNull(stages, "stages");
    }

    @Override
    public boolean commit(String tenantId, TaskReportEvidence evidence) {
        if (tenantId == null || tenantId.isBlank()) {
            throw new IllegalArgumentException("tenantId must not be blank");
        }
        Objects.requireNonNull(evidence, "evidence must not be null");
        if (evidence.bytes().isEmpty() || evidence.bytes().size() > TaskStatusReport.MAX_CANONICAL_BYTES) {
            throw new IllegalArgumentException("Durable completion requires bounded Native report evidence");
        }
        var status = evidence.report();
        requireFinishedAttempt(status);
        var job = store.findExecutionJob(status.getAttempt().getQueryOrJobId()).orElseThrow(() ->
                new IllegalArgumentException("Native artifact completion has no durable execution association"));
        if (!job.tenantId().equals(tenantId)) {
            throw new IllegalArgumentException(
                    "Native artifact completion differs from its exact tenant/job association");
        }
        if (!status.hasArtifactWork()) return completeProducer(job, status, evidence.bytes().toByteArray());
        ArtifactWorkReport report = status.getArtifactWork();
        if (!status.getAttempt().getQueryOrJobId().equals(report.getJobId())) {
            throw new IllegalArgumentException("Native artifact report differs from its durable execution");
        }
        byte[] bytes = evidence.bytes().toByteArray();
        boolean accepted = store.completePage(new GenerationPageCompletion(
                tenantId,
                job.jobId(), report.getPageId(), report.getFencingToken(),
                status.getAttempt().getControlEpoch(), bytes, Sha256Digests.sha256Hex(bytes),
                outputs(job, status),
                clock.instant(), new org.pangrova.generation.api.execution.GenerationExecutionOwner(
                        status.getAttempt().getExecutionOwner().getOwnerId(),
                        status.getAttempt().getExecutionOwner().getOwnerIncarnation(),
                        status.getAttempt().getExecutionOwner().getFencingToken())));
        if (accepted) {
            acceptedReport.ifPresent(consumer -> consumer.accept(job, evidence));
        }
        return accepted;
    }

    private List<GenerationOutput> outputs(GenerationJobKey key, TaskReport status) {
        var objects = status.getArtifactWork().getOutputsList();
        if (objects.stream().noneMatch(org.pangrova.protocol.v2.ArtifactObject::hasExactRevision)) {
            return objects.stream().map(GenerationArtifactReportEvidence::output).toList();
        }
        var job = store.findJob(key.tenantId(), key.jobId()).orElseThrow();
        if (GenerationArtifactReportEvidence.requiresOriginalGeneratedOutput(job.artifactType())) {
            var dispatch = store.loadAuthorizedDispatchSpec(key.tenantId(), key.jobId());
            return GenerationArtifactReportEvidence.projectStoredGeneratedOutputs(job.artifactId(), job.artifactType(),
                    job.stagingGeneration(), job.sourceId(), job.sourceSnapshot(),
                    dispatch.stageGraph().requireStage(status.getAttempt().getStageId()).bindingSetBytes(),
                    status.getArtifactWork());
        }
        if (objects.stream().noneMatch(object -> object.hasExactRevision()
                && object.getExactRevision().getProvider() == ExactObjectRevisionRef.Provider.PROVIDER_OSS)) {
            return objects.stream().map(GenerationArtifactReportEvidence::output).toList();
        }
        // A provider observation is not a route grant. Reopen the original
        // authorized terminal binding rather than deriving scope from the report.
        var dispatch = store.loadAuthorizedDispatchSpec(key.tenantId(), key.jobId());
        var cohort = TabularOutputCohortContract.fromFrozenStage(
                dispatch.stageGraph().requireStage(status.getAttempt().getStageId()), job.artifactId(),
                job.stagingGeneration(), job.sourceId(), job.sourceSnapshot()).orElseThrow();
        cohort.requireJob(job);
        var result = objects.stream().map(cohort::projectReportOutput).toList();
        cohort.requireOutputs(status.getArtifactWork().getPageId(), result);
        cohort.requireWriteBudget(result, dispatch.maxSpillBytes());
        return result;
    }

    private boolean completeProducer(org.pangrova.generation.api.identity.GenerationJobKey job,
            TaskReport status, byte[] bytes) {
        var attempt = status.getAttempt();
        var owner = attempt.getExecutionOwner();
        return stages.orElseThrow(() -> new IllegalStateException("No durable producer authority"))
                .completeProducer(new GenerationStageExecutionStore.ProducerCompletion(job,
                new org.pangrova.generation.api.execution.GenerationExecutionOwner(
                        owner.getOwnerId(), owner.getOwnerIncarnation(), owner.getFencingToken()),
                attempt.getStageId(), attempt.getPartitionId(), attempt.getPlanEpoch(), attempt.getAttemptId(),
                attempt.getFencingToken(), attempt.getControlEpoch(), bytes, clock.instant()));
    }

    private static void requireFinishedAttempt(TaskReport status) {
        if (!status.hasAttempt() || status.getState() != org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED) {
            throw new IllegalArgumentException("Native durable completion has no finished fenced report");
        }
        if (!status.getAttempt().hasExecutionOwner()) {
            throw new IllegalArgumentException("Native artifact completion has no execution owner");
        }
    }

}
