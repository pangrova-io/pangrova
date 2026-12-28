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

/** Publish one canonical result under its admitted RUN and exact rule identity. */
record MetaQualityResults(MetaSourceObjects objects, CoordinatorMetaCatalogAuthority.Access access,
        Scope scope, Instant expires) {
    void publish(StatementExecutionContext context, MetaQueryJournalPublisher.InitialQueryEvent binding,
            DataQualityRule rule, QualityMeasurementPayload payload) throws IOException {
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
                rule.executionIdentity(), rule);
        var event = QualityResultAuthorityClient.eventSha256(scope.tenant(), context.queryId(), rule.ruleId());
        var path = "governance/quality/" + event + "/" + verified.contentSha256() + ".bin";
        var prepared = objects.prepare(path, verified.bytes(), verified.contentSha256(),
                QualityMeasurementPayload.MAX_BYTES);
        var intent = new QualityResultAuthorityClient.Intent(binding.owner(), binding.acceptanceSha256(), scope,
                rule.ruleId(), prepared.target(), verified.contentSha256(), verified.sourceSha256(), actor);
        CoordinatorMetaSqlSessionAdmission.attestQualityResult(
                context.session().sqlSessionAdmission().orElseThrow(), runtime.sourceIssuerAuthority(),
                intent, deadline, workflow);
        current.run();
        MetaSourceObjects.committed(coordinator.mutateOrResolve(intent, new SourceObjectTransfer.Reserve(),
                deadline, workflow));
        objects.transfer(prepared, intent, provider, coordinator, deadline, workflow, current);
    }
}
