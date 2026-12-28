package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityMeasurementPayload;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QualityResultAuthorityClient;
import org.pangrova.metastore.client.QualityResultAuthorityClient.ReadResult.Committed;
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
            if (!binding.equals(MetaScheduledQualityRun.binding(context))) {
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
        var scheduled = MetaScheduledQualityRun.from(context);
        var intent = new QualityResultAuthorityClient.Intent(binding.owner(), binding.acceptanceSha256(), scope,
                verified.ruleRevision(), verified.ruleIds(), prepared.target(), verified.contentSha256(),
                verified.sourceSha256(), actor, scheduled.map(MetaScheduledQualityRun::issuer),
                java.util.Optional.empty());
        var writer = coordinator;
        if (scheduled.isPresent()) {
            writer = runtime.qualityResultIssuer();
        } else {
            CoordinatorMetaSqlSessionAdmission.attestQualityResult(
                    context.session().sqlSessionAdmission().orElseThrow(), runtime.sourceIssuerAuthority(),
                    intent, deadline, workflow);
        }
        current.run();
        MetaSourceObjects.committed(writer.mutateOrResolve(intent, new SourceObjectTransfer.Reserve(),
                deadline, workflow));
        var commit = objects.transfer(prepared, intent, provider, coordinator, deadline, workflow, current);
        var observation = coordinator.read(scope, catalogRevision, context.queryId(), verified.ruleIds().get(0),
                deadline, workflow);
        if (!(observation instanceof Committed stored) || !commit.equals(stored.receipt())
                || !verified.contentSha256().equals(stored.contentSha256())
                || !verified.sourceSha256().equals(stored.sourceSha256())) {
            throw new IOException("Quality commit was not confirmed on the original rule");
        }
        return read(objects, context.queryId(), rules, verified.ruleRevision(), binding.acceptanceSha256(),
                stored, workflow, current);
    }

    static QualityMeasurementPayload read(MetaSourceObjects objects, String execution, List<DataQualityRule> rules,
            long revision, String acceptance, Committed stored, MetaCallDeadline workflow, Runnable current)
            throws IOException {
        var ids = rules.stream().map(DataQualityRule::ruleId).toList();
        var subject = rules.get(0).executionIdentity();
        var event = QualityResultAuthorityClient.eventSha256(subject.tenantId(), execution, revision, ids);
        var path = "governance/quality/" + event + "/" + stored.contentSha256() + ".bin";
        if (stored.ruleRevision() != revision || !stored.ruleIds().equals(ids)
                || !stored.acceptanceSha256().equals(acceptance)
                || !path.equals(objects.location().requireRevisionPath(
                        objects.provider().storageType(), stored.original()))) {
            throw new IOException("Quality result does not match the original execution");
        }
        workflow.limit(stored.expiresAt());
        var bytes = objects.read(stored.original(), stored.contentSha256(), QualityMeasurementPayload.MAX_BYTES,
                workflow, current);
        var verified = verify(execution, rules, revision, stored, bytes);
        current.run();
        workflow.requireLive();
        return verified;
    }

    static QualityMeasurementPayload verify(String execution, List<DataQualityRule> rules, long revision,
            Committed stored, byte[] bytes) throws IOException {
        var verified = QualityMeasurementPayload.verify(bytes, execution, rules.get(0).executionIdentity(),
                revision, rules);
        if (!verified.contentSha256().equals(stored.contentSha256())
                || !verified.sourceSha256().equals(stored.sourceSha256())) {
            throw new IOException("Quality result commitments differ from the original");
        }
        return verified;
    }
}
