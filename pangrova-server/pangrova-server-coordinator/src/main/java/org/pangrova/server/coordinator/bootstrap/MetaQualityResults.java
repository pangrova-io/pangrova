package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityMeasurementPayload;
import org.pangrova.metastore.client.QualityResultAuthorityClient;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.SourceObjectTransfer;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.io.IOException;
import java.time.Instant;
import java.util.List;

/** Publish one complete measurement under the admitted RUN and its original selection. */
record MetaQualityResults(MetaSourceObjects objects, CoordinatorMetaCatalogAuthority.Access access,
        Scope scope, long catalogRevision, Instant expires) {
    QualityMeasurementPayload publish(StatementExecutionContext context,
            MetaQueryJournalPublisher.InitialQueryEvent binding,
            List<DataQualityRule> rules, QualityMeasurementPayload payload) throws IOException {
        var deadline = List.of(expires, binding.admissionExpiry(), binding.owner().anchor().expiresAt())
                .stream().min(Instant::compareTo).orElseThrow();
        var workflow = access.workflow();
        workflow.limit(deadline);
        Runnable current = () -> {
            access.requireLive();
            if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) {
                throw new AccessDeniedException("Quality execution admission changed");
            }
        };
        current.run();
        var runtime = access.runtime();
        var coordinator = runtime.qualityResultAuthority();
        var provider = runtime.qualityResultProvider().orElseThrow(
                () -> new IOException("Missing dedicated QualityResultProvider"));
        var actor = provider.requireProviderActor(provider.currentProviderActor(deadline, workflow), workflow);
        var verified = QualityMeasurementPayload.verify(payload.bytes(), context.queryId(),
                rules.get(0).executionIdentity(), payload.ruleRevision(), rules);
        var event = QualityResultAuthorityClient.eventSha256(scope.tenant(), context.queryId(),
                verified.ruleRevision(), verified.ruleIds());
        var path = "governance/quality/" + event + "/" + verified.contentSha256() + ".bin";
        var prepared = objects.prepare(path, verified.bytes(), verified.contentSha256(),
                QualityMeasurementPayload.MAX_BYTES);
        var intent = new QualityResultAuthorityClient.Intent(binding.owner(), binding.acceptanceSha256(), scope,
                verified.ruleRevision(), verified.ruleIds(), prepared.target(), verified.contentSha256(),
                verified.sourceSha256(), actor);
        CoordinatorMetaSqlSessionAdmission.attestQualityResult(
                context.session().sqlSessionAdmission().orElseThrow(), runtime.sourceIssuerAuthority(),
                intent, deadline, workflow);
        current.run();
        MetaSourceObjects.committed(coordinator.mutateOrResolve(intent, new SourceObjectTransfer.Reserve(),
                deadline, workflow));
        var commit = objects.transfer(prepared, intent, provider, coordinator, deadline, workflow, current);
        var observation = coordinator.read(scope, catalogRevision, context.queryId(), verified.ruleIds().get(0),
                deadline, workflow);
        if (!(observation instanceof QualityResultAuthorityClient.ReadResult.Committed stored)
                || verified.ruleRevision() != stored.ruleRevision() || !verified.ruleIds().equals(stored.ruleIds())
                || !commit.equals(stored.receipt()) || !stored.acceptanceSha256().equals(binding.acceptanceSha256())
                || !verified.contentSha256().equals(stored.contentSha256())
                || !verified.sourceSha256().equals(stored.sourceSha256())
                || !path.equals(objects.location().requireRevisionPath(
                        objects.provider().storageType(), stored.original()))) {
            throw new IOException("Quality commit was not confirmed on the original rule");
        }
        workflow.limit(stored.expiresAt());
        var bytes = objects.read(stored.original(), stored.contentSha256(), QualityMeasurementPayload.MAX_BYTES,
                workflow, current);
        current.run();
        return QualityMeasurementPayload.verify(bytes, context.queryId(), rules.get(0).executionIdentity(),
                payload.ruleRevision(), rules);
    }
}
