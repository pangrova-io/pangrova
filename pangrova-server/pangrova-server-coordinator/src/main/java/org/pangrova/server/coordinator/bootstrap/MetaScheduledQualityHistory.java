package org.pangrova.server.coordinator.bootstrap;

import io.grpc.StatusRuntimeException;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.runtime.quality.CronScheduler;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QualityResultAuthorityClient.ReadResult.Committed;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;

/** A read-only join of the original scheduled journal and the immutable measurement.
 * Only a proven absence before submission can allow a first execution. */
record MetaScheduledQualityHistory(CoordinatorMetaRuntime runtime, MetaQueryJournalPublisher journal,
        MetaSourceObjects objects) {
    private static final Duration READ_LIMIT = Duration.ofSeconds(5);

    Optional<QualityCheckResult> read(MetaScheduledQualityRun run) {
        var selected = run.selected();
        var scope = selected.scope();
        var subject = new SourceIssuerIntentCodec.Owner(scope.tenant(), scope.principal());
        try {
            var fence = runtime.currentProcessFence();
            if (!run.term().holder().equals(MetaLeadershipLease.maintenanceHolder(fence))) {
                throw new SecurityException("Scheduled history requires the elected process");
            }
            var origin = run.origin(new SourceIssuerIntentCodec.ScheduledQuality(
                    run.term().epoch(), fence.getGeneration(), fence.getToken()));
            var queryId = SourceIssuerIntentCodec.scheduledRunId(
                    subject.tenant(), origin.ruleId(), origin.scheduledAt());
            var scoped = SourceIssuerIntentCodec.scopedRequestCommitment(subject, origin, run.rawRequest());
            var request = new QueryAcceptanceRequest(subject.principal(), run.key(), scoped, null, false);
            var record = journal.completedScheduled(queryId, subject, request, run.acceptance());
            run.requireCurrent();
            if (record.isEmpty()) return Optional.empty();
            var deadline = MetaCallDeadline.absoluteAfter(READ_LIMIT);
            var workflow = MetaCallDeadline.start(deadline, READ_LIMIT);
            runtime.requireConfirmedReady(workflow);
            var result = runtime.qualityResultAuthority().read(scope, selected.catalogRevision(), queryId,
                    origin.ruleId(), deadline, workflow);
            if (!(result instanceof Committed stored)) throw new IOException("Missing committed measurement");
            var verified = MetaQualityResults.read(objects, queryId, List.of(selected.rule()), origin.ruleRevision(),
                    record.orElseThrow().accepted().acceptanceSha256(), stored, workflow,
                    () -> runtime.requireConfirmedReady(workflow));
            run.requireCurrent();
            workflow.requireLive();
            return Optional.of(verified.results().get(0));
        } catch (IOException | QueryRejectedException | IllegalStateException
                | IllegalArgumentException | StatusRuntimeException failure) {
            throw new CronScheduler.UnconfirmedException("Cannot confirm scheduled quality history", failure);
        }
    }

    QualityCheckResult resolve(MetaScheduledQualityRun run, Throwable failure) {
        return read(run).orElseThrow(() -> new CronScheduler.UnconfirmedException(
                "Scheduled quality outcome remains unknown", failure));
    }
}
