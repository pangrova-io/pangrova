package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.generation.source.GeneratedValueSourceEvidence;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.task.ConnectorMetadataCompilation;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metastore.client.GeneratedAppendAdmission;
import org.pangrova.metastore.client.GeneratedSourceHold;
import org.pangrova.metastore.client.GeneratedWorkReader;
import org.pangrova.metastore.client.GenerationClient;
import org.pangrova.coordinator.ai.embedding.GeneratedValueRetainedSource;
import org.pangrova.generation.api.job.GenerationSubmissionAuthority;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildSubmission;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.Supplier;

/** An original generated INSERT can schedule Native work only after its exact provider snapshot hold exists. */
final class MetaGeneratedBuilds implements org.pangrova.coordinator.ai.embedding.GeneratedAppendCompiler.Authority {
    private final Supplier<CoordinatorMetaRuntime> runtime;
    private final CatalogRegistry catalogs;

    MetaGeneratedBuilds(Supplier<CoordinatorMetaRuntime> runtime, CatalogRegistry catalogs) {
        this.runtime = Objects.requireNonNull(runtime);
        this.catalogs = Objects.requireNonNull(catalogs);
    }

    private static final java.time.Duration BUDGET = java.time.Duration.ofSeconds(30);

    GeneratedWorkReader.Scope scope(String tenant, Instant end, MetaCallDeadline workflow) {
        var term = term(end, workflow);
        return new GeneratedWorkReader.Scope(term.getHolder(), term.getEpoch(), tenant);
    }

    org.pangrova.protocol.meta.v1.LeadershipTerm term(Instant end, MetaCallDeadline workflow) {
        var active = runtime.get();
        active.requireConfirmedReady(workflow);
        var current = active.executionOwner(256).readLeadershipTerm(
                org.pangrova.protocol.meta.v1.LeadershipPurpose.MAINTENANCE_CONTROL, end);
        if (!current.hasObservation() || !current.getObservation().hasTerm()) throw invalid();
        var term = current.getObservation().getTerm();
        if (term.getReleased() || !active.currentProcessFence().equals(term.getHolder())) throw invalid();
        workflow.requireLive();
        return term;
    }

    @Override
    public void hold(WriteCommitEntry write, GeneratedColumnSet definitions,
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildDescriptor descriptor,
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin.Reservation pin,
            Runnable acquire, Runnable validate) {
        var end = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(end, BUDGET);
        var scope = scope(write.tenantId(), end, workflow);
        var active = runtime.get();
        try {
            var work = active.generatedPublication().work().original(scope, write.queryId(), end, workflow);
            var head = work.source();
            var source = pin.source();
            if (write.state() != WriteCommitState.COMMITTED || !source.queryId().equals(work.query())
                    || !work.fingerprint().equals(write.commitFingerprint()) || !work.fingerprint().equals(source.commitFingerprint())
                    || !pin.tenantId().equals(work.tenant()) || !pin.authority().principal().equals(work.principal())
                    || !write.principal().equals(work.principal()) || !head.uuid().toString().equals(source.tableUuid())
                    || !pin.sourceSnapshot().equals(Long.toString(head.snapshot())) || !pin.generation().equals(descriptor.targetGeneration())
                    || !pin.artifactId().equals(descriptor.artifactId()) || !head.catalog().equals(descriptor.catalogName())
                    || !head.schema().equals(descriptor.schemaName()) || !head.table().equals(descriptor.tableName())
                    || !matchesReceipt(write.authorizationReceipt(), pin.authority().authorizationScope())
                    || !work.declaration().equals(Sha256Digests.sha256Hex(definitions.toByteArray()))
                    || definitions.getDefinitionsList().stream().noneMatch(d -> d.getTargetColumn().equals(descriptor.targetColumn())
                            && Sha256Digests.sha256Hex(d.toByteArray()).equals(descriptor.definitionSha256()))) throw invalid();
            var authority = new GeneratedAppendAdmission(active.sourceActor(end), scope.holder(), scope.epoch(),
                    work, definitions, descriptor.targetColumn());
            var jobs = active.generationJobs();
            jobs.prepareGeneratedHold(authority, pin.generation(), false, end, workflow);
            active.requireConfirmedReady(workflow);
            acquire.run();
            validate.run();
            active.requireConfirmedReady(workflow);
            jobs.prepareGeneratedHold(authority, pin.generation(), true, end, workflow);
        } catch (IOException e) {
            throw new java.io.UncheckedIOException("Cannot retain the original generated append", e);
        }
    }

    @Override
    public void submit(WriteCommitEntry write, GeneratedColumnSet definitions, ConnectorSession session,
            java.util.List<GeneratedValueBuildSubmission> builds) {
        if (builds.size() != definitions.getDefinitionsCount()) throw invalid();
        for (int i = 0; i < builds.size(); i++) {
            if (!builds.get(i).descriptor().targetColumn().equals(definitions.getDefinitions(i).getTargetColumn())) throw invalid();
            var end = MetaCallDeadline.absoluteAfter(BUDGET);
            var wf = MetaCallDeadline.start(end, BUDGET);
            try {
                submit(scope(write.tenantId(), end, wf), write, definitions, builds.get(i), session, end, wf);
            } catch (IOException e) {
                throw new java.io.UncheckedIOException("Cannot commit original generated build", e);
            }
        }
    }

    static boolean matchesReceipt(WriteAuthorizationReceipt original, DeferredAuthorizationScope selected) {
        return selected.definitionSnapshot().isPresent()
                && original.equals(DeferredAuthorizationScopeCodec.encodeWriteReceipt(selected));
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
                || !matchesReceipt(write.authorizationReceipt(), build.dispatchSpec().authorizationScope())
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
                || hold.phase() != GeneratedSourceHold.Phase.PINNED) throw invalid();
        active.requireConfirmedReady(workflow);
        var deployment = RetainedCatalogDeployment.open(catalogs, table.catalog(), work.tenant())
                .requireExpected(source.catalogDeploymentSha256());
        try (var compilation = new ConnectorMetadataCompilation()) {
            compilation.execute(session, scoped -> {
                var metadata = deployment.queryCatalog(scoped).metadata();
                GeneratedValueSourceEvidence.validate(table, scoped, metadata, pin, deployment);
                return null;
            });
        }
        var after = client.work(work.tenant(), job.jobId(), deadline, workflow).orElseThrow();
        var confirmed = after.generatedHold().orElseThrow();
        if (!Arrays.equals(after.original().canonical(), original.canonical())
                || confirmed.phase() != GeneratedSourceHold.Phase.PINNED || !confirmed.owner().equals(hold.owner())) throw invalid();
        return job.jobId();
    }

    /** Worker dispatch and recovery use the original generation pin, never the Index service's owner. */
    static void validateHeld(Supplier<CoordinatorMetaRuntime> runtime, CatalogRegistry catalogs, GenerationJob job) {
        var end = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(end, BUDGET);
        var active = runtime.get();
        active.requireConfirmedReady(workflow);
        var jobs = active.generationJobs();
        var work = jobs.work(job.tenantId(), job.jobId(), end, workflow).orElseThrow();
        var pin = work.generatedHold().orElseThrow();
        var original = MetaGenerationJobs.restore(work.original());
        var dispatch = original.dispatch();
        var submitted = original.job();
        if (pin.phase() != GeneratedSourceHold.Phase.PINNED || !submitted.tenantId().equals(job.tenantId())
                || !submitted.jobId().equals(job.jobId()) || !submitted.artifactId().equals(job.artifactId())
                || !submitted.stagingGeneration().equals(job.stagingGeneration())
                || !submitted.sourceId().equals(job.sourceId()) || !submitted.sourceSnapshot().equals(job.sourceSnapshot())
                || !submitted.dependencySet().equals(job.dependencySet())
                || !submitted.idempotencyKey().equals(job.idempotencyKey())
                || !submitted.idempotencyKey().equals(GeneratedAppendAdmission.slot(pin.query(),pin.proposal(),pin.target()))
                || !job.sourceSnapshot().equals(Long.toString(pin.snapshot())) || work.cancelled().isPresent()) throw invalid();
        validatePhysical(catalogs, original, dispatch.principal(), pin.table(), pin.owner(), java.util.Optional.empty(),0);
        var after = jobs.work(job.tenantId(),job.jobId(),end,workflow).orElseThrow();
        if (!after.generatedHold().orElseThrow().equals(pin) || after.cancelled().isPresent()
                || !Arrays.equals(after.original().canonical(),work.original().canonical())) throw invalid();
        active.requireConfirmedReady(workflow);
    }

    static void validatePhysical(CatalogRegistry catalogs,MetaGenerationJobs.Original original,String reader,
            java.util.UUID uuid,String owner,java.util.Optional<String> incarnation,long revision) {
        validatePhysical(catalogs,original,reader,uuid,owner,incarnation,revision,java.util.Optional.empty());
    }
    static org.pangrova.connector.api.metadata.table.ConnectorReadSelection validatePhysical(CatalogRegistry catalogs,MetaGenerationJobs.Original original,String reader,
            java.util.UUID uuid,String owner,java.util.Optional<String> incarnation,long revision,java.util.Optional<String> datasetOwner) {
        var table = original.dispatch().authorizationScope().definitionSnapshot().orElseThrow().declaration().table();
        var job=original.job();
        var proof = job.dependencySet().nativeSourceIdentity(job.sourceId(),job.sourceSnapshot()).orElseThrow();
        if (!table.toString().equals(job.sourceId())) throw invalid();
        var session = new LookupSession(table,reader,job.tenantId());
        try (var compilation = new ConnectorMetadataCompilation()) {
            return compilation.execute(session, scoped -> {
                var deployment = RetainedCatalogDeployment.open(catalogs,table.catalog(),job.tenantId());
                if (incarnation.isPresent() && (!incarnation.orElseThrow().equals(deployment.descriptor().incarnationId())
                        || revision!=deployment.descriptor().revision())) throw invalid();
                var metadata = deployment.queryCatalog(scoped).metadata();
                var selected = GeneratedValueSourceEvidence.select(table,job.sourceSnapshot(),scoped,metadata);
                var identity = selected.evidence().schema().tableIdentity();
                if (!uuid.toString().equals(identity.formatTableUuid()) || !"ICEBERG".equals(identity.format())
                        || !proof.selectedIdentity().equals(selected.read().sourceIdentity())
                        || !proof.ownerIdentity().equals(selected.evidence().owner().identity())) throw invalid();
                var owned=metadata.getGeneratedValueSnapshotPinProvider(scoped).orElseThrow();
                owned.validateRetainedSnapshot(table.catalog(),table.schema(),table.table(),job.sourceSnapshot(),
                        org.pangrova.connector.api.index.SnapshotPinOwner.forGeneratedValueGeneration(owner),identity);
                if(datasetOwner.isPresent()){
                    var dataset=org.pangrova.connector.api.index.SnapshotPinOwner.fromId(datasetOwner.orElseThrow()).requireTrainingDataset();
                    metadata.getDatasetSourceHoldPinProvider(scoped).orElseThrow().validateRetainedSnapshot(
                            table.catalog(),table.schema(),table.table(),job.sourceSnapshot(),dataset,identity);
                }
                deployment.verifyCurrent();
                return selected.read();
            });
        }
    }

    private record LookupSession(QualifiedTableName table,String principal,String tenant) implements ConnectorSession {
        @Override public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return java.util.Optional.empty();
        }
        @Override public String getUser() {return principal;}
        @Override public java.util.Optional<String> getCatalog() {return java.util.Optional.of(table.catalog());}
        @Override public java.util.Optional<String> getSchema() {return java.util.Optional.of(table.schema());}
        @Override public java.util.Map<String,String> getProperties() {return java.util.Map.of("tenant_id",tenant);}
    }

    /** Only the drained cancellation may own cleanup. An active publication always keeps its real source. */
    void releaseCancelled(GeneratedWorkReader.Scope scope, GeneratedWorkReader.Work work,
            GeneratedValueSnapshotPin.Source source, GeneratedColumnSet definitions, String target,
            GenerationClient.Work observed, Instant end, MetaCallDeadline wf) throws IOException {
        if (observed.publication().isPresent() || work.publication().isPresent()) throw invalid();
        var hold = observed.generatedHold().orElseThrow();
        var stopped = observed.cancelled().orElseThrow();
        if (hold.phase() == GeneratedSourceHold.Phase.RELEASED) return;
        // The authoritative grace period and each issued Native attempt's drain are enforced by the state machine.
        if (Instant.now().isBefore(stopped.plus(java.time.Duration.ofHours(1)))) return;
        var active = runtime.get();
        var client = active.generationJobs();
        var original = MetaGenerationJobs.restore(observed.original());
        var job = original.job();
        var dispatch = original.dispatch();
        var head = work.source();
        var pin = new GeneratedValueSnapshotPin.Reservation(work.tenant(), job.artifactId(),
                job.stagingGeneration(), job.sourceId(), job.sourceSnapshot(), source,
                new GenerationSubmissionAuthority(work.tenant(), dispatch.principal(), dispatch.authorizationScope()),
                job.createdAt());
        if (!scope.tenant().equals(work.tenant()) || !work.tenant().equals(job.tenantId())
                || !work.principal().equals(dispatch.principal()) || !work.query().equals(source.queryId())
                || !work.fingerprint().equals(source.commitFingerprint())
                || !source.tableUuid().equals(head.uuid().toString()) || !hold.table().equals(head.uuid())
                || hold.snapshot() != head.snapshot() || !pin.sourceSnapshot().equals(Long.toString(head.snapshot()))
                || !pin.ownerDigest().equals(hold.owner()) || !hold.metadata().equals(head.metadataSha256())
                || !work.query().equals(hold.query()) || !work.proposal().equals(hold.proposal())
                || !target.equals(hold.target()) || !job.sourceId().equals(
                        new QualifiedTableName(head.catalog(), head.schema(), head.table()).toString())
                || job.dependencySet().nativeSourceIdentity(job.sourceId(), job.sourceSnapshot())
                        .filter(source.proof()::equals).isEmpty()
                || !scope.equals(scope(work.tenant(), end, wf))) throw invalid();
        var authority = new GeneratedAppendAdmission(active.sourceActor(end), scope.holder(), scope.epoch(),
                work, definitions, target);
        if (hold.phase() == GeneratedSourceHold.Phase.PINNED) {
            client.advanceGeneratedHold(authority, observed, end, wf);
            observed = client.generatedTarget(work, target, end, wf).orElseThrow();
            hold = observed.generatedHold().orElseThrow();
        }
        if (hold.phase() == GeneratedSourceHold.Phase.RELEASED) return;
        if (hold.phase() != GeneratedSourceHold.Phase.RELEASING || !pin.ownerDigest().equals(hold.owner())
                || observed.publication().isPresent() || observed.cancelled().filter(stopped::equals).isEmpty()
                || !scope.equals(scope(work.tenant(), end, wf))
                || !active.generatedPublication().work().original(scope, work.query(), end, wf).equals(work)) throw invalid();
        // The connector checks the exact table identity and owner and confirms its physical retirement;
        // repeating the same guarded operation after a crash cannot remove another generation's tag.
        GeneratedValueRetainedSource.release(pin, catalogs);
        if (!scope.equals(scope(work.tenant(), end, wf))) throw invalid();
        client.advanceGeneratedHold(authority, observed, end, wf);
        var after = client.generatedTarget(work, target, end, wf).orElseThrow().generatedHold().orElseThrow();
        if (!after.owner().equals(pin.ownerDigest()) || after.phase() != GeneratedSourceHold.Phase.RELEASED) throw invalid();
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
