package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.coordinator.streaming.CdcStreamExecution;
import org.pangrova.coordinator.streaming.CdcTaskCompletionRegistry;
import org.pangrova.coordinator.streaming.CdcTaskPlanner;
import org.pangrova.coordinator.streaming.CdcTaskPlanner.SourceOffsets;
import org.pangrova.coordinator.streaming.WorkerCdcTaskDispatcher;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.source.CdcSourceReader;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

/** Select one exact source range before allocating its durable Query occurrence and Worker. */
record MetaCdcWork(MetaScheduledCdc scheduled, MetaManagedInsert deployment, MetaWriteQualityGate quality,
        MetaWriteJournal journal, WorkerCdcTaskDispatcher dispatcher, CdcTaskCompletionRegistry completions) {
    private static final Duration CALL = Duration.ofSeconds(5);
    private static final Duration TASK = Duration.ofMinutes(5);
    private static final StageResourceGrant RESOURCES = StageResourceGrant.newBuilder().setCpuSlots(1)
            .setNativeMemoryBytes(256L * 1024 * 1024).setJvmHeapBytes(256L * 1024 * 1024).build();

    void run(StreamState stream, Definition selected, MetaStreamCheckpoints checkpoints,
            Optional<CdcSourceCommitIdentity> prior, SourceOffsets observed, CdcSourceReader reader,
            Runnable currentTerm) {
        var starts = MetaStreamCheckpoints.vector(selected);
        observed.requireCompleteCheckpoint(starts);
        if (observed.isIdle(starts)) return;
        var cursor = observed.startAfterOldestPending(starts, MetaStreamCheckpoints.order(selected, prior));
        var range = CdcTaskPlanner.planRanges(observed, starts, stream.batchOffsetsPerPartition(),
                StreamState.MAX_BATCH_OFFSETS_PER_PARTITION, 1, 1, cursor);
        if (range.groups().isEmpty() || dispatcher.eligibleWorkers(stream.tenantId(), RESOURCES) < 1) return;
        try (var target = MetaCdcSink.open(deployment, checkpoints.scope(), stream, scheduled.nativeControl())) {
            current(checkpoints, selected, currentTerm).requireSelected(selected);
            var grant = scheduled.request(stream, checkpoints.scope(), selected, checkpoints.holder(),
                    checkpoints.term(), range.starts(), range.ends(), target.stableId());
            var owner = grant.anchor();
            var limit = owner.expiresAt().isBefore(grant.initial().admissionExpiry())
                    ? owner.expiresAt() : grant.initial().admissionExpiry();
            var issued = new java.util.concurrent.atomic.AtomicReference<org.pangrova.protocol.v2.TaskRequest>();
            try {
                var security = SecurityContext.newBuilder().setTenantId(stream.tenantId())
                        .setPrincipal(stream.creatorIdentity()).build();
                var resources = RESOURCES.toBuilder().setGrantId(owner.executionId() + ":grant").build();
                long snapshot = target.version();
                var plan = CdcTaskPlanner.plan(stream, observed, target.plan(), starts,
                        StreamState.MAX_BATCH_OFFSETS_PER_PARTITION, StreamState.MAX_BATCH_OFFSETS_PER_PARTITION,
                        1, new CdcTaskPlanner.BatchWindow(1, cursor, checkpoints.term()), attempt(grant),
                        security, resources, limit.toEpochMilli(), target.physicalId(), snapshot);
                requireOriginal(stream, range, plan);
                var execution = new CdcStreamExecution(request -> {
                    current(checkpoints, selected, currentTerm).requireSelected(selected);
                    currentTerm.run();
                    if (!Instant.now().isBefore(limit)) throw new IllegalStateException("CDC execution expired");
                    dispatcher.dispatchManaged(request, bound -> {
                        currentTerm.run();
                        target.prepare(scheduled, grant, bound);
                        if (!issued.compareAndSet(null, bound)) {
                            throw new IllegalStateException("Repeated CDC issue");
                        }
                    });
                }, completions, prepared -> {
                    current(checkpoints, selected, currentTerm).requireSelected(selected);
                    return target.publish(grant, prepared, quality, journal, issued.get());
                }, (source, fingerprint) -> current(checkpoints, selected, currentTerm)
                        .acknowledgeOriginal(stream, grant, source, fingerprint), TASK, MetaStreamCheckpoints.watermark(selected));
                var intent = execution.execute(plan, target.plan(), stream, target.session(), snapshot,
                        grant.initial().timestampMillis(), owner.ownerId(), owner.ownerIncarnation(),
                        owner.fencingToken(), () -> {
                            currentTerm.run();
                            return SourceOffsets.observe(reader).inventory();
                        });
                scheduled.committed(grant, intent.commitFingerprint());
            } catch (RuntimeException failure) {
                if (issued.get() == null) {
                    try {
                        scheduled.rejectedBeforeDispatch(grant, "Original CDC window not dispatched");
                    } catch (RuntimeException unresolved) {
                        failure.addSuppressed(unresolved);
                    }
                }
                throw failure;
            }
        }
    }

    private static MetaStreamCheckpoints current(MetaStreamCheckpoints source, Definition selected,
            Runnable currentTerm) {
        currentTerm.run();
        var deadline = MetaCallDeadline.absoluteAfter(CALL);
        var workflow = MetaCallDeadline.start(deadline, CALL);
        return new MetaStreamCheckpoints(source.runtime(), source.scope(), selected, source.holder(), source.term(),
                deadline, workflow, () -> {
                    currentTerm.run();
                    workflow.requireLive();
                });
    }

    private static TaskAttemptId attempt(MetaScheduledCdc.Grant grant) {
        var owner = grant.anchor();
        return TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId()).setTaskId(owner.executionId() + "-task")
                .setPlanEpoch(1).setControlEpoch(grant.controlEpoch()).setFencingToken(owner.fencingToken())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()))
                .build();
    }

    private static void requireOriginal(StreamState stream, CdcTaskPlanner.RangeWindow selected,
            CdcTaskPlanner.CdcTaskPlan plan) {
        var ranges = plan.sourceIdentity(stream).ranges();
        if (plan.tasks().size() != 1 || ranges.size() != 1 || !plan.endOffsets().equals(selected.ends())) {
            throw new SecurityException("CDC plan changed the reserved window");
        }
        var range = ranges.get(0);
        var key = selected.starts().keySet().iterator().next();
        if (!key.topic().equals(range.topic()) || key.partition() != range.partition()
                || selected.starts().get(key) != range.startOffset() || selected.ends().get(key) != range.endOffset()) {
            throw new SecurityException("CDC task differs from the original range");
        }
    }
}
