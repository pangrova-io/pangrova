package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.ai.embedding.GeneratedValueRetainedSource;
import org.pangrova.coordinator.generation.source.GeneratedValueSourceEvidence;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.task.ConnectorMetadataCompilation;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metastore.client.GeneratedAppendAdmission;
import org.pangrova.metastore.client.GeneratedSourceHold;
import org.pangrova.metastore.client.GeneratedWorkReader;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildSubmission;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.Supplier;

/** An original generated INSERT can schedule Native work only after its exact provider snapshot hold exists. */
final class MetaGeneratedBuilds {
    private final Supplier<CoordinatorMetaRuntime> runtime;
    private final CatalogRegistry catalogs;

    MetaGeneratedBuilds(Supplier<CoordinatorMetaRuntime> runtime, CatalogRegistry catalogs) {
        this.runtime = Objects.requireNonNull(runtime);
        this.catalogs = Objects.requireNonNull(catalogs);
    }

    /** The retained provider validates the same pin on replay; dispatch never sees a mere INTENDED grant. */
    String submit(GeneratedWorkReader.Scope scope, WriteCommitEntry write, GeneratedColumnSet definitions,
            GeneratedValueBuildSubmission build, ConnectorSession session, Instant deadline, MetaCallDeadline workflow)
            throws IOException {
        var active = runtime.get();
        active.requireConfirmedReady(workflow);
        if (!scope.holder().equals(active.currentProcessFence())) throw invalid();
        var authority = active.generatedPublication().work();
        var work = authority.original(scope, write.queryId(), deadline, workflow);
        String target = build.descriptor().targetColumn();
        var pin = build.snapshot();
        var source = pin.source();
        var head = work.source();
        var table = new QualifiedTableName(head.catalog(), head.schema(), head.table());
        if (write.state() != WriteCommitState.COMMITTED || !work.fingerprint().equals(write.commitFingerprint())
                || !work.tenant().equals(write.tenantId()) || !work.principal().equals(write.principal())
                || !work.principal().equals(session.getUser()) || !work.tenant().equals(session.getProperties().get("tenant_id"))
                || !table.equals(write.authorizationReceipt().declaration().table())
                || !work.declaration().equals(write.authorizationReceipt().declaration().generatedColumnsSha256())
                || !Arrays.equals(write.authorizationReceipt().authorizationScope(),
                        DeferredAuthorizationScopeCodec.encode(build.dispatchSpec().authorizationScope()))
                || !source.queryId().equals(work.query()) || !source.commitFingerprint().equals(work.fingerprint())
                || !"iceberg".equalsIgnoreCase(source.format()) || !source.tableUuid().equals(head.uuid().toString())
                || !pin.sourceSnapshot().equals(Long.toString(head.snapshot()))
                || !head.catalog().equals(build.descriptor().catalogName()) || !head.schema().equals(build.descriptor().schemaName())
                || !head.table().equals(build.descriptor().tableName()) || !pin.authority().tenantId().equals(work.tenant())
                || !pin.authority().principal().equals(work.principal())
                || build.job().dependencySet().nativeSourceIdentity(pin.sourceId(), pin.sourceSnapshot())
                        .filter(source.proof()::equals).isEmpty()
                || definitions.getDefinitionsList().stream().noneMatch(d -> d.getTargetColumn().equals(target)
                        && Sha256Digests.sha256Hex(d.toByteArray()).equals(build.descriptor().definitionSha256()))) throw invalid();

        String slot = GeneratedAppendAdmission.slot(work.query(), work.proposal(), target);
        var client = active.generationJobs();
        var existing = client.work(work.tenant(), build.job().jobId(), deadline, workflow);
        var born = existing.map(value -> MetaGenerationJobs.restore(value.original()).job().createdAt())
                .orElse(build.job().createdAt());
        var job = withSlot(build.job(), slot, born);
        var transfer = new GeneratedAppendAdmission(active.sourceActor(deadline), scope.holder(), scope.epoch(),
                work, definitions, target);
        var original = MetaGenerationJobs.submission(job, build.dispatchSpec(), build.pages());
        if (existing.isEmpty()) client.submitGenerated(transfer, original, deadline, workflow);
        var stored = client.work(work.tenant(), job.jobId(), deadline, workflow).orElseThrow();
        // On retry only the original creation instant is reused; every frozen page, native target and scope must match.
        if (!Arrays.equals(stored.original().canonical(), original.canonical())) throw invalid();
        var hold = stored.generatedHold().orElseThrow();
        if (!hold.owner().equals(pin.ownerDigest()) || !hold.table().equals(head.uuid())
                || hold.snapshot() != head.snapshot() || !hold.metadata().equals(head.metadataSha256())
                || !hold.query().equals(work.query()) || !hold.proposal().equals(work.proposal()) || !hold.target().equals(target)
                || hold.phase() != GeneratedSourceHold.Phase.INTENDED && hold.phase() != GeneratedSourceHold.Phase.PINNED) throw invalid();
        active.requireConfirmedReady(workflow);
        var deployment = RetainedCatalogDeployment.open(catalogs, table.catalog(), work.tenant())
                .requireExpected(source.catalogDeploymentSha256());
        try (var compilation = new ConnectorMetadataCompilation()) {
            compilation.execute(session, scoped -> {
                var metadata = deployment.queryCatalog(scoped).metadata();
                if (hold.phase() == GeneratedSourceHold.Phase.INTENDED) {
                    GeneratedValueRetainedSource.acquire(table, scoped, metadata, pin, deployment);
                } else {
                    GeneratedValueSourceEvidence.validate(table, scoped, metadata, pin, deployment);
                }
                return null;
            });
        }
        if (hold.phase() == GeneratedSourceHold.Phase.INTENDED) client.advanceGeneratedHold(transfer, stored, deadline, workflow);
        var after = client.work(work.tenant(), job.jobId(), deadline, workflow).orElseThrow();
        var confirmed = after.generatedHold().orElseThrow();
        if (!Arrays.equals(after.original().canonical(), original.canonical())
                || confirmed.phase() != GeneratedSourceHold.Phase.PINNED || !confirmed.owner().equals(hold.owner())) throw invalid();
        return job.jobId();
    }

    private static GenerationJob withSlot(GenerationJob j, String slot, Instant born) {
        return new GenerationJob(j.tenantId(), j.jobId(), j.artifactId(), j.artifactType(), j.stagingGeneration(),
                j.sourceId(), j.sourceSnapshot(), j.executionKind(), j.dependencySet(), j.emptyPartitionPolicy(),
                j.stagingUri(), j.formatId(), j.formatMajor(), j.formatMinor(), j.schemaSha256(), j.writerBuildId(),
                j.encryptionKeyRef(), slot, j.expectedPages(), j.completedPages(), j.state(), j.publicationFencingToken(),
                born, born, born);
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException("Generated Native work differs from the original committed append or held source");
    }
}
