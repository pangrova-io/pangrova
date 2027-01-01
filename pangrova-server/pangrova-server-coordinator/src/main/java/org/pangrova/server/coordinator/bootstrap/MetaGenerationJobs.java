package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation.ReadCandidate;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.page.GenerationPageCompletion;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.codec.execution.GenerationStageGraphCodec;
import org.pangrova.metastore.client.GeneratedAppendAdmission;
import org.pangrova.metastore.client.GeneratedSourceHold;
import org.pangrova.metastore.client.GenerationClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.persistence.generation.api.job.GenerationPublicationRecovery;
import org.pangrova.persistence.generation.api.execution.GenerationPartitionPreparation;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** One durable original for direct submissions, catalog exports and scheduler recovery. */
final class MetaGenerationJobs implements GenerationPublicationRecovery, GenerationPartitionPreparation {
    private static final Duration BUDGET = Duration.ofSeconds(10);
    private final Supplier<CoordinatorMetaRuntime> runtime;

    private final MetaDatasetExportDispatch datasetDispatch;
    private final MetaGeneratedAnnDispatch annDispatch;

    MetaGenerationJobs(Supplier<CoordinatorMetaRuntime> runtime) {
        this(runtime, null, null);
    }

    MetaGenerationJobs(Supplier<CoordinatorMetaRuntime> runtime, MetaDatasetExportDispatch datasetDispatch,
            MetaGeneratedAnnDispatch annDispatch) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        this.datasetDispatch = datasetDispatch;
        this.annDispatch = annDispatch;
    }

    void requireSubmitted(GenerationClient.Submission expected) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        requireSubmitted(expected, deadline, MetaCallDeadline.start(deadline, BUDGET));
    }

    void requireSubmitted(GenerationClient.Submission expected, Instant deadline, MetaCallDeadline workflow) {
        var stored = runtime.get().generationJobs().original(expected.tenant(), expected.job(), deadline, workflow)
                .orElseThrow(() -> new IllegalStateException("Missing catalog export submission"));
        if (!Arrays.equals(expected.canonical(), stored.canonical())) {
            throw new IllegalStateException("Catalog export submission changed");
        }
        restore(stored);
    }

    Optional<Original> original(String tenant, String job) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        return runtime.get().generationJobs().original(tenant, job, deadline, MetaCallDeadline.start(deadline, BUDGET))
                .map(MetaGenerationJobs::restore);
    }

    @Override
    public Optional<GenerationLease> claimNextPage(String tenant, String job, ExecutionAnchor anchor,
            long epoch, Duration duration, Instant now) {
        var execution = new GenerationJobKey(tenant, job).executionId();
        var active = runtime.get();
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        active.requireConfirmedReady(workflow);
        var client = active.generationJobs();
        var work = client.work(tenant, job, deadline, workflow).orElseThrow();
        if (work.nextPage().isEmpty()) return Optional.empty();
        var original = restore(work.original());
        if (!original.dispatch().stageGraph().exchanges().isEmpty()) {
            // No stage runtime took this graph. Defer the original job through the bounded
            // scheduler path, before leasing any page. Other jobs in the poll can still run.
            throw new GenerationSourceUnqualifiedException("Relational exchanges require an atomic stage cohort");
        }
        int rank = work.nextPage().orElseThrow();
        String pageId = work.initial().get(rank).id();
        var page = original.pages().stream().filter(p -> p.pageId().equals(pageId)).findFirst().orElseThrow();
        if (!page.dependencyPageIds().isEmpty() && MetaGenerationReceipts.textDependencies(client,work,original,page,deadline,workflow).isEmpty()) {
            // A missing original Native precursor means not yet ready, not a failed job.
            return Optional.empty();
        }
        var owner = MetaQueryOwner.from(active).requireOwner(anchor, execution, deadline);
        Instant expiry = expiry(anchor, duration, now);
        long fence = client.lease(work, owner, epoch, rank, 0, expiry, deadline, workflow);
        active.requireConfirmedReady(workflow);
        return Optional.of(new GenerationLease(tenant, job, page.pageId(), page.stageId(), page.partitionId(),
                page.pageOrdinal(), page.kind(), page.splits(), page.dependencyPageIds(), 0, fence, anchor.ownerId(),
                epoch, expiry, anchor));
    }

    @Override
    public Optional<Instant> renewPage(GenerationLease lease, Duration duration, Instant now) {
        var active = runtime.get();
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var original = lease.executionAnchor();
        var current = active.currentReadOwner(original.executionId(), deadline, workflow);
        if (!original.ownerId().equals(current.ownerId()) || !original.ownerIncarnation().equals(current.ownerIncarnation())
                || original.fencingToken() != current.fencingToken() || lease.attemptId() != 0) return Optional.empty();
        var owner = MetaQueryOwner.from(active).requireOwner(current, original.executionId(), deadline);
        var client = active.generationJobs();
        var work = client.work(lease.tenantId(), lease.jobId(), deadline, workflow).orElseThrow();
        var pages = work.initial();
        for (int rank = 0; rank < pages.size(); rank++) {
            var page = pages.get(rank);
            if (!page.id().equals(lease.pageId())) continue;
            if (page.stage() != lease.stageId() || page.partition() != lease.partitionId()
                    || page.ordinal() != lease.pageOrdinal()) return Optional.empty();
            Instant expiry = expiry(current, duration, now);
            client.lease(work, owner, lease.ownerEpoch(), rank, lease.fencingToken(), expiry, deadline, workflow);
            return Optional.of(expiry);
        }
        return Optional.empty();
    }

    record Published(GenerationManifest manifest, List<GenerationOutput> outputs, List<GenerationPageCompletion> reports) {
        Published {
            outputs = List.copyOf(outputs);
            reports = List.copyOf(reports);
        }
    }

    List<GenerationPageCompletion> cancelledReceipts(String tenant, String job, int issued) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var client = runtime.get().generationJobs();
        var work = client.work(tenant, job, deadline, workflow).orElseThrow();
        if (work.cancelled().isEmpty() || work.publication().isPresent()) {
            throw new IllegalStateException("Expected an immutable cancelled export");
        }
        return MetaGenerationReceipts.cancelled(client, work, issued, deadline, workflow);
    }

    Optional<Published> published(String tenant, String job) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var client = runtime.get().generationJobs();
        var selected = client.work(tenant, job, deadline, workflow);
        if (selected.isEmpty() || selected.orElseThrow().publication().isEmpty()) return Optional.empty();
        return Optional.of(replayPublished(client, selected.orElseThrow(), deadline, workflow));
    }

    private static Published replayPublished(GenerationClient client, GenerationClient.Work work,
            Instant deadline, MetaCallDeadline workflow) {
        var proof = work.publication().orElseThrow();
        var result = MetaGenerationReceipts.read(client, work, proof.publishedAt(), deadline, workflow).orElseThrow();
        var manifest = result.selected().manifest();
        if (!proof.manifest().equals(manifest.manifestSha256()) || !proof.reports().equals(result.digest())
                || !proof.publishedAt().equals(manifest.publishedAt())) {
            throw new IllegalStateException("Generation publication differs from its accepted report cohort");
        }
        return result.selected();
    }

    @Override
    public Optional<GenerationJob> findJob(String tenant, String job) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var client = runtime.get().generationJobs();
        return client.work(tenant, job, deadline, workflow).map(work -> {
            var original = restore(work.original()).job();
            var reported = work.reported();
            if (work.publication().isEmpty() && work.cancelled().isEmpty() && work.failed().isEmpty() && reported.isEmpty()) return original;
            var receipt = work.publication().map(ignored -> replayPublished(client, work, deadline, workflow));
            var proof = work.publication();
            var state = proof.isPresent() ? GenerationJobState.PUBLISHED : work.failed().isPresent() ? GenerationJobState.FAILED : work.cancelled().isPresent()
                    ? GenerationJobState.CANCELLED : reported.orElseThrow().completed() == original.expectedPages()
                    ? GenerationJobState.READY_TO_PUBLISH : GenerationJobState.RUNNING;
            return withProgress(original,
                    receipt.map(v -> v.reports().size()).orElseGet(() -> reported.map(GenerationClient.ReportedProgress::completed).orElseGet(()->work.failed().map(GenerationClient.FailedPage::reported).orElse(0))),
                    state,
                    proof.map(GenerationClient.Publication::revision).orElse(0L), proof.map(GenerationClient.Publication::publishedAt)
                            .orElseGet(() -> work.cancelled().orElseGet(() -> work.failed().map(GenerationClient.FailedPage::at).orElseGet(()->reported.orElseThrow().lastCompletedAt()))));
        });
    }

    private static GenerationJob withProgress(GenerationJob original, int completed, GenerationJobState state,
            long fence, Instant updatedAt) {
        return new GenerationJob(original.tenantId(), original.jobId(), original.artifactId(), original.artifactType(),
                original.stagingGeneration(), original.sourceId(), original.sourceSnapshot(), original.executionKind(),
                original.dependencySet(), original.emptyPartitionPolicy(), original.stagingUri(), original.formatId(),
                original.formatMajor(), original.formatMinor(), original.schemaSha256(), original.writerBuildId(),
                original.encryptionKeyRef(), original.idempotencyKey(), original.expectedPages(),
                completed, state, fence, original.publicationExpectedUpdatedAt(), original.createdAt(), updatedAt);
    }

    @Override
    public GenerationDispatchSpec loadAuthorizedDispatchSpec(String tenant, String job) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var work = runtime.get().generationJobs().work(tenant, job, deadline, MetaCallDeadline.start(deadline, BUDGET))
                .orElseThrow();
        if (work.cancelled().isPresent() || work.grant().isEmpty()) {
            throw new org.pangrova.security.api.exception.AuthorizationDeniedException("Unavailable Generation grant");
        }
        return restore(work.original()).dispatch();
    }

    java.util.function.Function<DataSplit, List<ExactReceipt>> exportReadOriginals(
            GenerationJob job, List<ReadCandidate> candidates) {
        if (candidates.stream().noneMatch(c -> DurableSourceReadPreparation.ordinaryS3Lance(c.split()))) {
            return ignored -> { throw new IllegalArgumentException("No S3 export inputs in this request"); };
        }
        return exportInputs(job, candidates)::originals;
    }

    List<DataSplit> verifyExportReadReceipts(GenerationJob job, List<ReadCandidate> candidates, List<DataSplit> selected) {
        if (selected.size() != candidates.size()) throw new IllegalArgumentException("Changed export scan roster");
        if (candidates.stream().noneMatch(c -> DurableSourceReadPreparation.ordinaryS3Lance(c.split()))) return selected;
        var inputs = exportInputs(job, candidates);
        for (int i = 0; i < candidates.size(); i++) {
            var candidate = candidates.get(i);
            if (DurableSourceReadPreparation.ordinaryS3Lance(candidate.split())) {
                inputs.verify(candidate, selected.get(i));
            }
        }
        return List.copyOf(selected);
    }

    private MetaDatasetExportDispatch.Inputs exportInputs(GenerationJob job, List<ReadCandidate> candidates) {
        var firstExpiry = candidates.stream().mapToLong(ReadCandidate::deadline).min().orElseThrow();
        var deadline = Instant.ofEpochMilli(Math.min(firstExpiry, MetaCallDeadline.absoluteAfter(BUDGET).toEpochMilli()));
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var active = runtime.get();
        active.requireConfirmedReady(workflow);
        var client = active.generationJobs();
        var work = client.work(job.tenantId(), job.jobId(), deadline, workflow).orElseThrow();
        var execution = new GenerationJobKey(job.tenantId(), job.jobId()).executionId();
        var anchor = active.currentReadOwner(execution, deadline, workflow);
        var owner = MetaQueryOwner.from(active).requireOwner(anchor, execution, deadline);
        return MetaDatasetExportDispatch.inputs(active, work, owner, job, candidates, deadline, workflow);
    }

    static int position(GenerationClient.Work work, String pageId) {
        var pages = work.initial();
        for (int index = 0; index < pages.size(); index++) {
            if (pages.get(index).id().equals(pageId)) return index;
        }
        throw new IllegalArgumentException("Unclaimed Generation page");
    }

    @Override
    public void recordDispatch(GenerationLease lease, String workerId, String host, int port, byte[] canonicalSeal) {
        final org.pangrova.protocol.v2.TaskAdmissionSealRequest seal;
        try {
            seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.parseFrom(canonicalSeal);
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Missing generation task admission seal", invalid);
        }
        if (!java.util.Arrays.equals(seal.toByteArray(), canonicalSeal)
                || seal.getDeadlineEpochMs() > lease.expiresAt().toEpochMilli()
                || seal.getAttempt().getStageId() != lease.stageId()
                || seal.getAttempt().getPartitionId() != lease.partitionId()
                || seal.getAttempt().getAttemptId() != lease.attemptId()) {
            throw new IllegalArgumentException("Generation seal differs from the leased partition");
        }
        var active = runtime.get();
        var deadline = Instant.ofEpochMilli(Math.min(seal.getDeadlineEpochMs(),
                MetaCallDeadline.absoluteAfter(BUDGET).toEpochMilli()));
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        active.requireConfirmedReady(workflow);
        var client = active.generationJobs();
        var work = client.work(lease.tenantId(), lease.jobId(), deadline, workflow).orElseThrow();
        int index = position(work, lease.pageId());
        var anchor = lease.executionAnchor();
        var owner = MetaQueryOwner.from(active).requireOwner(anchor, anchor.executionId(), deadline);
        client.issue(work, owner, lease.ownerEpoch(), index, lease.fencingToken(), workerId, host, port, seal,
                deadline, workflow);
        active.requireConfirmedReady(workflow);
    }

    @Override
    public boolean completePage(GenerationPageCompletion receipt) {
        var active = runtime.get();
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var client = active.generationJobs();
        var work = client.work(receipt.tenantId(), receipt.jobId(), deadline, workflow).orElseThrow();
        var original = restore(work.original());
        var page = original.pages().stream().filter(v -> v.pageId().equals(receipt.pageId())).findFirst().orElseThrow();
        int index = position(work, page.pageId());
        MetaGenerationReceipts.requireCompletion(original, page, receipt);
        if (work.publication().isPresent()) {
            var accepted = replayPublished(client, work, deadline, workflow).reports().get(index);
            return Arrays.equals(accepted.reportBytes(), receipt.reportBytes());
        }
        var execution = new GenerationJobKey(receipt.tenantId(), receipt.jobId()).executionId();
        var anchor = active.currentReadOwner(execution, deadline, workflow);
        if (!receipt.executionOwner().equals(GenerationExecutionOwner.from(anchor))) return false;
        var owner = MetaQueryOwner.from(active).requireOwner(anchor, execution, deadline);
        MetaGenerationMultipart.requireVerified(client, work, index, original, page, receipt, deadline, workflow);
        client.complete(work, owner, receipt.ownerEpoch(), index, receipt.fencingToken(), receipt.reportBytes(),
                deadline, workflow);
        if (readyToPublish(work, original.job())) {
            // Meta compares every accepted receipt again in the publication transaction.
            var cohort = MetaGenerationReceipts.read(client, work, Instant.EPOCH, deadline, workflow);
            if (cohort.isPresent()) {
                var candidate = cohort.orElseThrow();
                client.publish(work, owner, receipt.ownerEpoch(), index, receipt.fencingToken(),
                        candidate.selected().manifest().manifestSha256(), candidate.digest(), deadline, workflow);
            }
        }
        return true;
    }

    private static boolean readyToPublish(GenerationClient.Work work, GenerationJob job) {
        if (work.publication().isPresent() || work.cancelled().isPresent() || work.failed().isPresent()
                || work.grant().isEmpty() || work.nextPage().isPresent()
                || !GenerationPublicationRecovery.supports(job)) return false;
        if (!GenerationOutputTypeIds.GENERATED_COLUMN_VALUES.equals(job.artifactType())) {
            return work.generatedHold().isEmpty();
        }
        return work.generatedHold().filter(pin -> pin.phase() == GeneratedSourceHold.Phase.PINNED
                && job.idempotencyKey().equals(GeneratedAppendAdmission.slot(pin.query(), pin.proposal(), pin.target()))
                && job.sourceSnapshot().equals(Long.toString(pin.snapshot()))).isPresent();
    }

    @Override
    public void publishAccepted(GenerationJobKey key, ExecutionAnchor anchor) {
        var active = runtime.get();
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        active.requireConfirmedReady(workflow);
        var owner = MetaQueryOwner.from(active).requireOwner(anchor, key.executionId(), deadline);
        var client = active.generationJobs();
        var selected = client.work(key.tenantId(), key.jobId(), deadline, workflow);
        if (selected.isEmpty()) return;
        var work = selected.orElseThrow();
        if (!readyToPublish(work, restore(work.original()).job())) return;
        var cohort = MetaGenerationReceipts.read(client, work, Instant.EPOCH, deadline, workflow).orElseThrow();
        var report = cohort.selected().reports().get(0);
        client.publish(work, owner, report.ownerEpoch(), 0, report.fencingToken(),
                cohort.selected().manifest().manifestSha256(), cohort.digest(), deadline, workflow);
    }

    @Override
    public boolean deferUnqualifiedRunnableJob(GenerationJob observed, Instant available, String reason, Instant now) {
        return change(observed.tenantId(), observed.jobId(), Optional.of(observed), Optional.empty(),
                GenerationClient.Change.DEFER, reason, available);
    }

    @Override
    public boolean cancelJob(String tenant, String job, String reason, Instant now) {
        return change(tenant, job, Optional.empty(), Optional.empty(), GenerationClient.Change.CANCEL, reason, now);
    }

    /** A verified failure before dispatch cannot invent an absent output or a Worker receipt. */
    public boolean failPage(GenerationLease lease,String reason,Instant now) {
        return change(lease.tenantId(),lease.jobId(),Optional.empty(),Optional.of(lease),
                GenerationClient.Change.FAIL_UNISSUED,reason,now);
    }

    List<GenerationPageCompletion> failedReceipts(String tenant,String job) {
        var deadline=MetaCallDeadline.absoluteAfter(BUDGET);
        var wf=MetaCallDeadline.start(deadline,BUDGET);
        var client=runtime.get().generationJobs();var work=client.work(tenant,job,deadline,wf).orElseThrow();
        if(work.publication().isPresent()||work.cancelled().isPresent()) throw new IllegalStateException("Expected original failed Dataset export");
        return MetaGenerationReceipts.cancelled(client,work,work.failed().orElseThrow().reported(),deadline,wf);
    }

    @Override
    public boolean retryPage(GenerationLease lease, Instant available, String reason, Instant now) {
        return change(lease.tenantId(), lease.jobId(), Optional.empty(), Optional.of(lease),
                GenerationClient.Change.RETURN_UNISSUED, reason, available);
    }

    private boolean change(String tenant, String job, Optional<GenerationJob> observed, Optional<GenerationLease> lease,
            GenerationClient.Change action, String reason, Instant after) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var active = runtime.get();
        var client = active.generationJobs();
        var work = client.work(tenant, job, deadline, workflow).orElseThrow();
        if (work.publication().isPresent() || work.cancelled().isPresent() || work.failed().isPresent()) return false;
        if (observed.isPresent() && !observed.orElseThrow().equals(restore(work.original()).job())) return false;
        var execution = new GenerationJobKey(tenant, job).executionId();
        var anchor = active.currentReadOwner(execution, deadline, workflow);
        if (lease.isPresent() && !GenerationExecutionOwner.from(lease.orElseThrow().executionAnchor())
                .equals(GenerationExecutionOwner.from(anchor))) return false;
        var owner = MetaQueryOwner.from(active).requireOwner(anchor, execution, deadline);
        client.change(work, owner, action, lease.map(l -> position(work, l.pageId())).orElse(0),
                lease.map(GenerationLease::fencingToken).orElse(0L), lease.map(GenerationLease::ownerEpoch).orElse(0L),
                reason, after, deadline, workflow);
        return true;
    }

    private record Current(GenerationDispatchSpec dispatchSpec, ExecutionAnchor executionAnchor,
            java.util.Set<String> currentDirectRoles) implements org.pangrova.generation.api.execution.CurrentGenerationAuthority {}

    @Override
    public <T> T prepareLeasedPartition(GenerationLease lease, Instant now,
            Function<org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PreparedPartition,
                    T> prepare) {
        var active = runtime.get();
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var work = active.generationJobs().work(lease.tenantId(), lease.jobId(), deadline, workflow).orElseThrow();
        var original = restore(work.original());
        var grant = work.grant().orElseThrow(() -> new org.pangrova.security.api.exception.AuthorizationDeniedException(
                "Generation requires an exact current source read policy"));
        var page = original.pages().stream().filter(v -> v.pageId().equals(lease.pageId())).findFirst().orElseThrow();
        var dispatch = original.dispatch();
        if (!work.canPrepareTask() || !lease.expiresAt().isAfter(now)
                || !dispatch.stageGraph().exchanges().isEmpty() || lease.attemptId() != 0
                || !lease.dependencyPageIds().equals(page.dependencyPageIds())
                || page.stageId() != lease.stageId() || page.partitionId() != lease.partitionId()
                || page.kind() != lease.kind() || page.pageOrdinal() != lease.pageOrdinal()
                || !page.splits().equals(lease.splits())) {
            throw new IllegalStateException("Page differs from the current single-stage lease");
        }
        var current = active.currentReadOwner(lease.executionAnchor().executionId(), deadline, workflow);
        if (!GenerationExecutionOwner.from(current).equals(GenerationExecutionOwner.from(lease.executionAnchor()))) {
            throw new IllegalStateException("Generation execution is fenced");
        }
        var stage = dispatch.stageGraph().requireStage(lease.stageId());
        boolean generatedIndex = original.job().dependencySet()
                .nativeGeneratedVectorIdentity(original.job().sourceId(), original.job().sourceSnapshot()).isPresent();
        var publications = generatedIndex
                ? Objects.requireNonNull(annDispatch, "No generated index publication authority configured")
                        .prepare(active, work, original, lease, deadline, workflow)
                : stage.template().publicationReads().isEmpty()
                        ? java.util.Map.<org.pangrova.generation.api.graph.template.GenerationStageTemplate.PublicationRead,
                                org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PublishedInput>of()
                        : Objects.requireNonNull(datasetDispatch, "No original Dataset publication authority configured")
                                .prepare(active, original, lease, deadline, workflow);
        var dependencies=page.dependencyPageIds().isEmpty()?List.<GenerationOutput>of():MetaGenerationReceipts.textDependencies(active.generationJobs(),work,original,page,deadline,workflow)
                .orElseThrow(()->new IllegalStateException("Text index predecessor no longer selects its exact output"));
        var authority = new Current(dispatch, lease.executionAnchor(), grant.roles());
        return prepare.apply(new org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore
                .PreparedPartition(authority, original.job(), lease, publications, dependencies, List.of()));
    }

    private static Instant expiry(ExecutionAnchor anchor, Duration duration, Instant now) {
        if (duration.isNegative() || duration.isZero()) throw new IllegalArgumentException("Positive lease required");
        Instant proposed = now.plus(duration);
        return proposed.isBefore(anchor.expiresAt()) ? proposed : anchor.expiresAt();
    }

    /** Execution lookup revalidates the declaration, table identity, source roster and current ACL.
     * Meta checks them again with the protection horizon and grant in the lease transaction. */
    void validateNativeIndex(GenerationJob job, CoordinatorNativeIndexOutputDeployment writer) {
        if (!GenerationPublicationRecovery.supports(job)
                || !(GenerationOutputTypeIds.VECTOR_INDEX.equals(job.artifactType())
                || GenerationOutputTypeIds.TEXT_INDEX.equals(job.artifactType()))
                || !writer.geometry().tenant().equals(job.tenantId())) {
            throw new IllegalStateException("Unqualified Native index execution");
        }
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var active = runtime.get();
        active.requireConfirmedReady(workflow);
        var original = executionOriginal(active.generationJobs(),
                new GenerationJobKey(job.tenantId(), job.jobId()).executionId(), deadline, workflow)
                .orElseThrow(() -> new IllegalStateException("Native index declaration or source no longer eligible"));
        if (!job.equals(withProgress(original.job(), job.completedPages(), job.state(),
                job.publicationFencingToken(), job.updatedAt()))) {
            throw new IllegalStateException("Native index execution differs from the observed submission");
        }
        var geometry = writer.geometry();
        writer.proof().requireNativeIndexOutput(geometry.sha256());
        org.pangrova.coordinator.indexing.ddl.NativeIndexSubmissionPlanner.requireStoredOutput(original.dispatch(),
                new org.pangrova.coordinator.indexing.ddl.DurableIndexBuildService.AdmittedIndexOutput(
                        geometry.authorityFor(job.stagingUri()), geometry.readBytes(), geometry.writeBytes()));
    }

    private static Optional<Original> executionOriginal(GenerationClient client, String executionId,
            Instant deadline, MetaCallDeadline workflow) {
        return client.execution(executionId.substring("artifact:".length()), deadline, workflow).map(row -> {
            var original = restore(row);
            var key = new GenerationJobKey(original.job().tenantId(), original.job().jobId());
            if (!key.executionId().equals(executionId)) {
                throw new IllegalStateException("Foreign generation execution mapping");
            }
            return original;
        });
    }

    @Override
    public Optional<GenerationJobKey> findExecutionJob(String executionId) {
        if (!executionId.matches("artifact:[a-f0-9]{64}")) {
            return Optional.empty();
        }
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        return executionOriginal(runtime.get().generationJobs(), executionId, deadline,
                MetaCallDeadline.start(deadline, BUDGET))
                .map(original -> new GenerationJobKey(original.job().tenantId(), original.job().jobId()));
    }

    @Override
    public Optional<GenerationDispatchSpec> findDispatchSpec(String tenantId, String jobId) {
        return original(tenantId, jobId).map(Original::dispatch);
    }

    @Override
    public List<RunnableJob> listRunnableJobs(int limit, long availableMemoryBytes, Instant now) {
        return select(false, limit, availableMemoryBytes);
    }

    @Override
    public List<GenerationJobKey> listReadyForPublication(int limit, Instant now) {
        return select(true, limit, Long.MAX_VALUE).stream().map(RunnableJob::key).toList();
    }

    private List<RunnableJob> select(boolean ready, int limit, long availableMemory) {
        if (limit <= 0 || availableMemory <= 0) {
            return List.of();
        }
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var client = runtime.get().generationJobs();
        var jobs = new ArrayList<RunnableJob>();
        var cursor = Optional.<GenerationClient.Position>empty();
        do {
            var page = client.schedule(ready, Math.min(128, limit - jobs.size()),
                    availableMemory, cursor, deadline, workflow);
            for (var item : page.jobs()) {
                var id = item.position();
                jobs.add(new RunnableJob(new GenerationJobKey(id.tenant(), id.job()), item.memory()));
            }
            cursor = page.next();
        } while (jobs.size() < limit && cursor.isPresent());
        return List.copyOf(jobs);
    }

    private record Dispatch(String tenant, String job, String principal, byte[] graph, String graphSha256,
            byte[] authorization, long memory, int threads, long spill, long timeout) {
        static Dispatch from(GenerationDispatchSpec spec) {
            return new Dispatch(spec.tenantId(), spec.jobId(), spec.principal(),
                    GenerationStageGraphCodec.encode(spec.stageGraph()),
                    GenerationStageGraphCodec.sha256(spec.stageGraph()),
                    DeferredAuthorizationScopeCodec.encode(spec.authorizationScope()), spec.maxMemoryBytes(),
                    spec.maxThreads(), spec.maxSpillBytes(), spec.taskTimeoutMillis());
        }

        GenerationDispatchSpec restore() {
            return new GenerationDispatchSpec(job, GenerationStageGraphCodec.decode(graph, graphSha256),
                    tenant, principal, DeferredAuthorizationScopeCodec.decode(authorization),
                    memory, threads, spill, timeout);
        }
    }

    record Original(GenerationJob job, GenerationDispatchSpec dispatch, List<GenerationPage> pages) {
        Original {
            pages = List.copyOf(pages);
        }
    }

    /** A generated graph carries the entire original INSERT model set, even for a single target. */
    static void requireGeneratedModels(String source, DeferredAuthorizationScope authority,
            List<ModelSnapshot> selected) {
        var definition = authority.definitionSnapshot().orElseThrow(
                () -> new SecurityException("Missing generated INSERT authority"));
        if (!definition.declaration().hasGeneratedColumns() || definition.synchronousWrite().isPresent()
                || !source.equals(definition.declaration().table().toString())
                || !definition.models().equals(selected)) {
            throw new SecurityException("Generated dispatch differs from the original source or model revisions");
        }
    }

    static GenerationClient.Submission submission(GenerationJob job, GenerationDispatchSpec dispatch,
            List<GenerationPage> pages) {
        pages = List.copyOf(pages);
        var expected = pages.isEmpty() ? GenerationJobState.READY_TO_PUBLISH : GenerationJobState.QUEUED;
        if (GenerationOutputTypeIds.GENERATED_COLUMN_VALUES.equals(job.artifactType())) {
            requireGeneratedModels(job.sourceId(), dispatch.authorizationScope(), dispatch.stageGraph().modelSnapshots());
        }
        boolean export = job.executionKind() == GenerationExecutionKind.EXPORT;
        if (export != (dispatch.stageGraph().purpose() == GenerationGraphPurpose.RELATIONAL_EXPORT)
                || !job.jobId().equals(dispatch.jobId()) || !job.tenantId().equals(dispatch.tenantId())
                || job.state() != expected || job.expectedPages() != pages.size()
                || job.completedPages() != 0 || job.publicationFencingToken() != 0) {
            throw new IllegalArgumentException("Generation must start from its original dispatch and complete page set");
        }
        if (dispatch.stageGraph().stages().stream().mapToLong(stage -> stage.parallelism()).sum() != pages.size()) {
            throw new IllegalArgumentException("Generation requires every partition of its frozen stage graph");
        }
        // Validate the exact source allocated to each persisted page before its first Meta write.
        // A gather input is not a local scan of the terminal partition.
        boolean tabularExport = export && org.pangrova.generation.api.constants.GenerationOutputTypeIds.TABULAR_EXPORT
                .equals(job.artifactType());
        var allocation = tabularExport ? org.pangrova.generation.codec.execution.GenerationSourceAllocation.of(job) : null;
        if (allocation != null) allocation.requireVectorCoverage(dispatch.stageGraph());
        var byId = pages.stream().collect(Collectors.toUnmodifiableMap(GenerationPage::pageId, Function.identity()));
        for (var page : pages) {
            var stage = dispatch.stageGraph().requireStage(page.stageId());
            if (allocation != null) allocation.decode(page.splits(), stage.sourceKeys(), false);
            if (!job.jobId().equals(page.jobId()) || stage.pageKind() != page.kind()
                    || page.partitionId() >= stage.parallelism()
                    || !byId.keySet().containsAll(page.dependencyPageIds())
                    || page.dependencyPageIds().stream().anyMatch(id -> byId.get(id).stageId() >= page.stageId())) {
                throw new IllegalArgumentException("Generation page does not belong to its job and stage");
            }
        }
        var permissions = dispatch.authorizationScope().permissions().stream().map(permission ->
                new GenerationClient.Access(permission.table().catalog(), permission.table().schema(),
                        permission.table().table(), permission.privilege().name())).toList();
        var inputs = pages.stream().map(page -> new GenerationClient.Page(page.pageId(), page.stageId(),
                page.partitionId(), page.pageOrdinal(), page.maxAttempts(), document(page))).toList();
        return new GenerationClient.Submission(job.tenantId(), dispatch.principal(), job.jobId(), job.artifactId(),
                job.stagingGeneration(), job.artifactType(), job.executionKind().name(), job.idempotencyKey(),
                job.dependencySet().sha256(), ChronoUnit.MICROS.between(Instant.EPOCH, job.createdAt()),
                dispatch.maxMemoryBytes(), permissions, document(job), document(Dispatch.from(dispatch)), inputs);
    }

    static Original restore(GenerationClient.Submission value) {
        var job = read(value.document(), GenerationJob.class);
        var dispatch = read(value.dispatch(), Dispatch.class).restore();
        var pages = value.pages().stream().map(page -> read(page.document(), GenerationPage.class)).toList();
        if (!Arrays.equals(value.canonical(), submission(job, dispatch, pages).canonical())) {
            throw new IllegalStateException("Generation documents disagree with their immutable identity");
        }
        return new Original(job, dispatch, pages);
    }

    private static ByteString document(Object value) {
        return ByteString.copyFromUtf8(CanonicalJsonMapper.writeValueAsStringUnchecked(value));
    }

    private static <T> T read(ByteString value, Class<T> type) {
        return CanonicalJsonMapper.readExactValueUnchecked(value.toStringUtf8(), type);
    }
}
