package org.pangrova.coordinator.file.importing;

import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.common.enums.StagePublicationMode;

import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.StageImportPublication;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

import static org.pangrova.persistence.file.api.importing.ExactStagePreparation.preparationOwner;

/** Reconciles public Stage intent through the existing parent execution and exact V160 physical evidence. */
public final class StageImportJobService implements AutoCloseable {
    private static final int MAX_POLL_JOBS = 256;
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(StageImportJobService.class);
    private final StageImportJobStore jobs;
    private final StageImportPublication imports;
    private final Ownership ownership;
    private final Authority authority;
    private final Discovery discovery;
    private final Preparation preparation;
    private final ChildWriter child;
    private final Optional<ExactWriteHandoff> exactWriteHandoff;
    private final StagePublicationMode publicationMode;
    private final ManagedFileCapabilityKeyring exactKeys;
    private final int maxJobs;
    private static final long CLOSE_DRAIN_SECONDS = 5;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ReentrantLock polling = new ReentrantLock();

    /** Resolves exact scoped storage/table authority from current durable roles, not login group claims. */
    public interface Authority {
        StageImportJobStore.Submission resolve(String tenantId, UserIdentity authenticated, StageImportRequest request);
        UserIdentity current(StageImportJobStore.Submission submission);
        /**
         * Rechecks current durable authority while the original Stage store holds its publication gate.
         *
         * @param submission original import owner and frozen authority identities
         * @return authorized durable actor, without opening a second publication lock
         */
        default UserIdentity currentDiscovery(StageImportJobStore.Submission submission) {
            return current(submission);
        }
        long currentBaseVersion(StageImportJobStore.Submission submission);
    }

    @FunctionalInterface
    public interface Discovery {
        FileStat head(StageImportJobStore.Submission submission, String relativePath, UserIdentity identity);
    }

    /** Preparation may not report success until the exact admitted Worker result is joined. */
    public interface Preparation {
        /** Reconcile verified objects with the durable source acknowledgements before choosing more work. */
        default StageImportStore.State confirmed(StageImportStore.State state, UserIdentity actor,
                ExecutionAnchor anchor) {
            return state;
        }

        default List<StageImportManifest.JoinedExactCopy> confirmedExact(StageImportManifest manifest,
                List<StageImportManifest.JoinedExactCopy> copies, UserIdentity actor, ExecutionAnchor anchor) {
            return copies;
        }

        void recoverPredecessors(StageImportManifest manifest, UserIdentity identity, ExecutionAnchor anchor);
        void cleanupPending(StageImportManifest manifest, UserIdentity identity, ExecutionAnchor anchor);
        void signalCancellation(StageImportManifest manifest, UserIdentity identity, ExecutionAnchor anchor);
        StageImportManifest.VerifiedCopy prepare(StageImportManifest manifest, StageImportManifest.Source source,
                                                UserIdentity identity, ExecutionAnchor anchor);
        default ManagedFileRevision prepareExact(StageImportManifest manifest, StageImportManifest.Source source,
                UserIdentity identity, ExecutionAnchor anchor) {
            throw new IllegalStateException("No installed exact Stage preparation owner");
        }
    }

    /** The normal query/commit authority owns actual child execution, acceptance and retirement. */
    public interface ChildWriter {
        Optional<StageImportStore.SnapshotPublication> advance(StageImportStore.State state,
                StageImportStore.StageWriteIntent binding, StageImportRows.Plan plan,
                UserIdentity actor, ExecutionAnchor parent, boolean allowSubmission);
        void requestCancellation(StageImportStore.StageWriteIntent binding);
        boolean terminalFailure(StageImportManifest manifest, StageImportStore.StageWriteIntent binding);
    }

    /** A separately qualified internal handoff, using the same Stage job and parent reconciliation fence. */
    public interface ExactWriteHandoff {
        boolean clientImportsEnabled();
        void requireDestination(StageImportJobStore.Submission submission);

        /** Terminal only when the original Stage owner has reconciled durable evidence. */
        Optional<StageImportTerminal> advance(StageImportManifest manifest, UserIdentity identity,
                ExecutionAnchor parent);
        Optional<StageImportTerminal> cancel(StageImportManifest manifest, UserIdentity identity,
                ExecutionAnchor parent);
    }

    /** Reuses actual HA ownership; no extra poller lease or fabricated fencing token. */
    public interface Ownership {
        Optional<ExecutionAnchor> acquire(String executionId);
        boolean release(ExecutionAnchor anchor);
    }

    /** Uses exact recovery-grant release rather than a latest-owner lookup. */
    public static Ownership ownership(HighAvailabilityCoordinationService coordination, String coordinatorId) {
        Objects.requireNonNull(coordination);
        return new Ownership() {
            @Override
            public Optional<ExecutionAnchor> acquire(String executionId) {
                return coordination.acquireQueryOwnership(executionId, coordinatorId)
                        ? Optional.of(coordination.requireExecutionAnchor(executionId)) : Optional.empty();
            }

            @Override
            public boolean release(ExecutionAnchor anchor) {
                // A Stage parent is a renewable work scope: its durable terminal is in Stage.
                // Releasing it as a terminal SQL execution would permanently forbid GC and recovery.
                return coordination.yieldExecution(anchor);
            }
        };
    }

    public record Dependencies(StageImportJobStore jobs, StageImportPublication imports,
            Ownership ownership, Authority authority, Discovery discovery,
            Preparation preparation, ChildWriter child) {}

    /** Public response does not expose object paths, FILE grants or internal execution authority. */
    public record Status(UUID importId, String state, int requestedSources, int discoveredSources,
                         String manifestSha256, String failureCode, String requestSha256) {}

    /** Bounded, live source observations from a single metadata snapshot, never a FILE read grant. */
    public record SourcePage(Status status, int offset, Integer nextOffset,
            List<StageImportJobStore.SourceObservation> sources) {
        public SourcePage {
            Objects.requireNonNull(status);
            sources = List.copyOf(sources);
        }

        @Override
        public List<StageImportJobStore.SourceObservation> sources() { return List.copyOf(sources); }
    }

    /** Binds one bounded job reconciliation owner to the actual storage and query ports. */
    public StageImportJobService(Dependencies dependencies, int maxJobs, StagePublicationMode publicationMode,
            ManagedFileCapabilityKeyring exactKeys) {
        this(dependencies, maxJobs, publicationMode, exactKeys, Optional.empty());
    }

    /** Allows the original poller to continue a frozen private job only on a qualified host. */
    public StageImportJobService(Dependencies dependencies, int maxJobs, StagePublicationMode publicationMode,
            ManagedFileCapabilityKeyring exactKeys, Optional<ExactWriteHandoff> exactWriteHandoff) {
        this.exactWriteHandoff = Objects.requireNonNull(exactWriteHandoff);
        if (exactWriteHandoff.isPresent() && publicationMode != StagePublicationMode.EXACT_VERSIONED) {
            throw new IllegalArgumentException("Frozen write handoff requires the private exact Stage queue");
        }
        jobs = Objects.requireNonNull(dependencies.jobs());
        imports = Objects.requireNonNull(dependencies.imports());
        ownership = Objects.requireNonNull(dependencies.ownership());
        authority = Objects.requireNonNull(dependencies.authority());
        discovery = Objects.requireNonNull(dependencies.discovery());
        preparation = Objects.requireNonNull(dependencies.preparation());
        this.publicationMode = Objects.requireNonNull(publicationMode);
        this.exactKeys = exactKeys;
        child = dependencies.child();
        if (publicationMode == StagePublicationMode.GOVERNED_CONTENT ? child == null || exactKeys != null
                : child != null || exactKeys == null) {
            throw new IllegalArgumentException("Stage completion must match its single installed publication mode");
        }
        if (maxJobs <= 0 || maxJobs > MAX_POLL_JOBS) {
            throw new IllegalArgumentException("Invalid Stage work bound");
        }
        this.maxJobs = maxJobs;
    }

    private boolean governedImport() {
        return publicationMode == StagePublicationMode.GOVERNED_CONTENT;
    }

    /** Private preparation and read credentials alone never expose the client lifecycle. */
    public boolean publicImportEnabled() {
        return governedImport() || exactWriteHandoff.filter(ExactWriteHandoff::clientImportsEnabled).isPresent();
    }

    /** Both HTTP surfaces must use the same durable queue, subject authority and publication mode. */
    public boolean usesSource(StageImportPublication store, StageImportCurrentAuthority current) {
        return imports == store && authority == current && publicationMode == current.publicationMode();
    }

    /** The installed role determines the publication mode. Request fields cannot select it. */
    public Status submit(String tenantId, UserIdentity authenticated, StageImportRequest request) {
        requirePublic();
        return submitCurrentMode(tenantId, authenticated, request);
    }

    /** Private host invocation only; never registered as a public resource or child permit. */
    public void submitPrivateExact(String tenantId, UserIdentity authenticated, StageImportRequest request) {
        if (governedImport()) throw new AccessDeniedException("No private exact Stage host");
        submitCurrentMode(tenantId, authenticated, request);
    }

    private Status submitCurrentMode(String tenantId, UserIdentity authenticated, StageImportRequest request) {
        var existing = jobs.find(request.importId(), tenantId, authenticated.principal());
        if (existing.isPresent()) {
            var job = existing.orElseThrow();
            var submission = job.submission();
            current(submission);
            if (!submission.stageId().equals(request.stageId())
                    || !submission.destination().tableId().equals(request.destinationTableId().toString())
                    || !submission.selection().equals(request.selection())) {
                throw new AccessDeniedException("Stage idempotency intent differs");
            }
            return status(job);
        }
        var submission = authority.resolve(tenantId, authenticated, request);
        if (!submission.importId().equals(request.importId()) || !submission.tenantId().equals(tenantId)
                || !submission.principal().equals(authenticated.principal())
                || !submission.stageId().equals(request.stageId())
                || !submission.destination().tableId().equals(request.destinationTableId().toString())
                || !submission.selection().equals(request.selection())) {
            throw new AccessDeniedException("Stage admission authority differs");
        }
        return status(jobs.submit(submission, current(submission)));
    }

    /** Accepts only an authenticated bounded page; unsealed submissions cannot dispatch. */
    public StageImportJobStore.IntakeReceipt intake(String tenantId, UserIdentity authenticated,
            StageImportRequest request, StageImportJobStore.IntakePage page) {
        requirePublic();
        if (!request.selection().equals(page.selection())) {
            throw new IllegalArgumentException("Stage intake page differs");
        }
        var submission = authority.resolve(tenantId, authenticated, request);
        if (!submission.importId().equals(request.importId()) || !submission.tenantId().equals(tenantId)
                || !submission.principal().equals(authenticated.principal())
                || !submission.stageId().equals(request.stageId())
                || !submission.destination().tableId().equals(request.destinationTableId().toString())
                || !submission.selection().equals(request.selection())) {
            throw new AccessDeniedException("Stage intake authority differs");
        }
        return jobs.intake(submission, page, () -> requireIntakeAuthority(submission, authenticated));
    }

    /** Resolves the original durable header and activates only the authenticated canonical complete selection. */
    public Status sealIntake(UUID id, String tenant, UserIdentity authenticated) {
        requirePublic();
        return status(jobs.sealIntake(id, tenant, authenticated.principal(),
                submission -> requireIntakeAuthority(submission, authenticated)));
    }

    private void requireIntakeAuthority(StageImportJobStore.Submission submission, UserIdentity authenticated) {
        requireMode(submission);
        exactWriteHandoff.ifPresent(handoff -> handoff.requireDestination(submission));
        requireDiscoveryActor(authenticated, authority.currentDiscovery(submission));
    }

    /** Reports import status under its current original authority. */
    public Status describe(UUID id, String tenantId, UserIdentity authenticated) {
        requirePublic();
        var job = required(id, tenantId, authenticated);
        current(job.submission());
        return status(job);
    }

    /** Observes only the submitting subject's positive checkpoints, with current exact resource authority. */
    public SourcePage describeSources(UUID id, String tenantId, UserIdentity authenticated, int offset, int limit) {
        requirePublic();
        StageImportJobStore.requirePage(offset, limit);
        var page = jobs.sources(id, tenantId, authenticated.principal(), offset, limit)
                .orElseThrow(() -> new AccessDeniedException("Unknown Stage import"));
        current(page.job().submission());
        return new SourcePage(status(page.job()), page.offset(), page.nextOffset(), page.sources());
    }

    /** Records cancellation before requesting the exact active Worker seal. */
    public Status cancel(UUID id, String tenantId, UserIdentity authenticated) {
        requirePublic();
        return cancelCurrentMode(id, tenantId, authenticated);
    }

    /** Private host cancellation retains the original frozen intent and all exact physical roots. */
    public void cancelPrivateExact(UUID id, String tenantId, UserIdentity authenticated) {
        if (governedImport()) throw new AccessDeniedException("No private exact Stage host");
        cancelCurrentMode(id, tenantId, authenticated);
    }

    private Status cancelCurrentMode(UUID id, String tenantId, UserIdentity authenticated) {
        var job = required(id, tenantId, authenticated);
        var actor = current(job.submission());
        var cancelled = jobs.cancel(id, tenantId, actor);
        // The intent is durable before any control request. An active blocking transfer must receive
        // its exact existing Worker seal without waiting for the next poll to finish.
        if (cancelled.manifest().isPresent() && cancelled.terminal().isEmpty()) {
            try {
                ownership.acquire(cancelled.submission().executionId()).ifPresent(owner -> {
                    var manifest = cancelled.manifest().orElseThrow();
                    if (!governedImport()
                            && preparationOwner(imports).observeFrozenExactIntent(manifest, actor, owner).isPresent()) {
                        // A cancelled read cannot start further I/O; an uncertain original remains retained.
                        releaseFrozenParentWhenJoined(manifest, actor, owner);
                    } else {
                        preparation.signalCancellation(manifest, actor, owner);
                    }
                });
            } catch (RuntimeException pending) {
                // Another owner or an entered Worker may still be draining. The poller reconciles it.
                LOG.debug("event=stage_import_cancel_drain_pending importId={} cause={}", id,
                        pending.getClass().getSimpleName());
            }
        }
        return status(cancelled);
    }

    /** Host poller invokes one bounded pass. No second ownership or background worker is invented. */
    public int pollOnce() {
        if (closed.get() || !polling.tryLock()) return 0;
        try {
            if (closed.get()) return 0;
            int advanced = 0;
            for (UUID id : jobs.runnable(publicationMode, maxJobs, exactWriteHandoff.isPresent())) {
                var anchor = ownership.acquire("stage-import:" + id);
                if (anchor.isEmpty()) continue;
                var owner = anchor.orElseThrow();
                try {
                    if (advance(id, owner)) advanced++;
                } catch (RuntimeException blocked) {
                    // Unknown commit/worker state is retained. A future owner must reconcile exact evidence.
                    try {
                        jobs.defer(id, owner);
                    } catch (RuntimeException fenceLost) {
                        // A successor, not this stale process, owns future reconciliation.
                        blocked.addSuppressed(fenceLost);
                    }
                    if (LOG.isDebugEnabled()) {
                        var frames = blocked.getStackTrace();
                        LOG.debug("event=stage_import_deferred importId={} cause={} origin={}", id,
                                blocked.getClass().getSimpleName(), frames.length == 0 ? "unknown" : frames[0]);
                    }
                }
            }
            return advanced;
        } finally {
            polling.unlock();
        }
    }

    /** Recovery of a Stage parent is separate from SQL query orphan retirement. */
    public void recoverClaim(ExecutionAnchor anchor) {
        if (!anchor.executionId().startsWith("stage-import:")) throw new IllegalArgumentException("Not Stage parent");
        UUID id = UUID.fromString(anchor.executionId().substring("stage-import:".length()));
        var job = jobs.owned(id, anchor);
        requireMode(job.submission());
        requireQualifiedTerminal(job);
        if (job.terminal().isPresent()) {
            ownership.release(anchor);
        } else if (!governedImport() && job.manifest().isPresent()) {
            var actor = current(job.submission());
            var manifest = job.manifest().orElseThrow();
            if (recoverExactTerminal(job, manifest, actor, anchor)) return;
            if (preparationOwner(imports).observeFrozenExactIntent(manifest, actor, anchor).isPresent()) {
                releaseFrozenParentWhenJoined(manifest, actor, anchor);
            }
        }
    }

    @Override
    public void close() {
        closed.set(true);
        try {
            if (!polling.tryLock(CLOSE_DRAIN_SECONDS, java.util.concurrent.TimeUnit.SECONDS)) {
                throw new IllegalStateException("Stage job reconciliation did not drain");
            }
            polling.unlock();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Stage job reconciliation drain interrupted", interrupted);
        }
    }

    private boolean recoverExactTerminal(StageImportJobStore.Job job, StageImportManifest manifest,
            UserIdentity actor, ExecutionAnchor owner) {
        var terminal = preparationOwner(imports).observeFrozenWriteTerminal(manifest, actor, owner);
        if (terminal.isEmpty()) return false;
        if (terminal.orElseThrow() == StageImportTerminal.PUBLISHED && exactWriteHandoff.isEmpty()) {
            throw new IllegalStateException("Private Stage has no qualified publication");
        }
        finish(job, terminal.orElseThrow(), owner);
        return true;
    }

    private void releaseFrozenParentWhenJoined(StageImportManifest manifest, UserIdentity actor,
            ExecutionAnchor owner) {
        if (preparationOwner(imports).frozenReadMayRelease(manifest.importId(), manifest.sha256(), actor, owner)) {
            ownership.release(owner);
        }
    }

    private boolean advance(UUID id, ExecutionAnchor owner) {
        var poll = jobs.poll(id, owner);
        if (poll instanceof StageImportJobStore.DiscoveryStep step) {
            var identity = current(step.submission());
            if (step.cancelRequested()) {
                finish(jobs.owned(id, owner), StageImportTerminal.ABORTED, owner);
            } else {
                advanceDiscovery(step, identity, owner);
            }
            return true;
        }
        var job = (StageImportJobStore.Job) poll;
        requireMode(job.submission());
        requireQualifiedTerminal(job);
        if (job.terminal().isPresent()) {
            ownership.release(owner);
            return false;
        }
        var identity = current(job.submission());
        var manifest = job.manifest().orElseThrow();
        if (!governedImport() && recoverExactTerminal(job, manifest, identity, owner)) return true;
        if (!governedImport() && preparationOwner(imports).observeFrozenExactIntent(manifest, identity, owner).isPresent()) {
            if (exactWriteHandoff.isEmpty()) {
                // A preparation-only host never re-mints or dispatches a frozen child.
                releaseFrozenParentWhenJoined(manifest, identity, owner);
                return false;
            }
            var handoff = exactWriteHandoff.orElseThrow();
            var terminal = job.cancelRequested()
                    ? handoff.cancel(manifest, identity, owner) : handoff.advance(manifest, identity, owner);
            if (terminal.isPresent()) {
                finish(job, terminal.orElseThrow(), owner);
                return true;
            }
            jobs.defer(id, owner);
            return false;
        }
        return advanceSealed(job, manifest, identity, owner);
    }

    private boolean advanceSealed(StageImportJobStore.Job job, StageImportManifest manifest, UserIdentity identity,
            ExecutionAnchor owner) {
        UUID id = manifest.importId();
        var state = preparation.confirmed(imports.seal(manifest, identity, owner), identity, owner);
        if (state.published().isPresent()) {
            if (!governedImport()) throw new IllegalStateException("Private Stage has no qualified publication");
            finish(job, StageImportTerminal.PUBLISHED, owner);
            return true;
        }
        if (state.aborted()) {
            finish(job, StageImportTerminal.ABORTED, owner);
            return true;
        }
        preparation.recoverPredecessors(manifest, identity, owner);
        if (jobs.owned(id, owner).cancelRequested()) {
            if (governedImport()) {
                preparation.cleanupPending(manifest, identity, owner);
                cancelOwned(job, state, identity, owner);
            } else {
                // Existing exact reservations remain retained; no governed upload cleanup or physical release.
                imports.abort(id, manifest.sha256(), identity, owner);
                finish(job, StageImportTerminal.ABORTED, owner);
            }
            return true;
        }
        if (!governedImport()) return advanceExact(job, manifest, identity, owner);
        var pending = manifest.sources().stream()
                .filter(source -> !state.joinedSources().contains(source.sha256())).findFirst();
        if (pending.isPresent()) {
            preparation.prepare(manifest, pending.orElseThrow(), current(job.submission()), owner);
            // Durable join, not the returned object, determines whether this source advanced.
            var actor = current(job.submission());
            var observed = imports.read(id, manifest.sha256(), actor, owner);
            return preparation.confirmed(observed, actor, owner).joinedSources().contains(pending
                    .orElseThrow().sha256());
        }
        advanceChild(job, state, identity, owner, true);
        return true;
    }

    private boolean advanceExact(StageImportJobStore.Job job, StageImportManifest manifest, UserIdentity identity,
            ExecutionAnchor owner) {
        UUID id = manifest.importId();
        var joined = preparation.confirmedExact(manifest,
                preparationOwner(imports).observeJoinedExactFiles(id, manifest.sha256(), identity, owner), identity, owner);
        var completedSources = new HashSet<String>();
        joined.forEach(copy -> completedSources.add(copy.receipt().sourceSha256()));
        var pending = manifest.sources().stream().filter(source -> !completedSources.contains(source.sha256()))
                .findFirst();
        if (pending.isPresent()) {
            preparation.prepareExact(manifest, pending.orElseThrow(), current(job.submission()), owner);
            String source = pending.orElseThrow().sha256();
            var actor = current(job.submission());
            var observed = preparationOwner(imports).observeJoinedExactFiles(id, manifest.sha256(), actor, owner);
            return preparation.confirmedExact(manifest, observed, actor, owner).stream()
                    .anyMatch(copy -> copy.receipt().sourceSha256().equals(source));
        }
        var plan = StageImportRows.exactPlan(manifest, joined, exactKeys, job.submission().destination().target());
        var write = binding(job.submission(), plan, authority.currentBaseVersion(job.submission()));
        var intent = new StageImportStore.FrozenExactIntent(write, StageImportRows.freezeExactRows(plan, exactKeys));
        preparationOwner(imports).freezeExactIntent(id, manifest.sha256(), intent, current(job.submission()), owner);
        // Only a verified immutable freeze ends this private preparation pass; it is NOT terminal publication.
        preparationOwner(imports).requireFrozenExactIntent(id, manifest.sha256(), current(job.submission()), owner);
        ownership.release(owner);
        return true;
    }

    private void advanceDiscovery(StageImportJobStore.DiscoveryStep step, UserIdentity identity,
            ExecutionAnchor owner) {
        var submission = step.submission();
        UUID id = submission.importId();
        var missing = step.nextPath();
        Runnable reauthorize = () -> requireDiscoveryActor(identity, authority.currentDiscovery(submission));
        if (missing.isEmpty()) {
            jobs.sealDiscovery(id, owner, reauthorize);
            return;
        }
        String path = missing.orElseThrow();
        FileStat stat = discovery.head(submission, path, identity);
        if (!path.equals(stat.path())) {
            throw new IllegalArgumentException("Stage discovery HEAD differs from the requested source");
        }
        var observed = stat.immutableVersionId() == null ? null
                : new StageImportManifest.Source(path, stat.immutableVersionId(), stat.etag(), stat.size());
        boolean rejected = observed == null || !submission.matchesExpectedSource(observed);
        // A blocked or in-flight Worker HEAD is not authorization to enroll its outcome.
        if (rejected) {
            jobs.rejectDiscovery(id, stat, owner, reauthorize);
            ownership.release(owner);
        } else {
            jobs.checkpointDiscovery(id, observed, owner, reauthorize);
        }
    }

    private static void requireDiscoveryActor(UserIdentity issued, UserIdentity current) {
        if (current == null || !issued.principal().equals(current.principal()) || !current.groups().isEmpty()) {
            throw new AccessDeniedException("Stage discovery lost its original durable principal");
        }
    }

    private void advanceChild(StageImportJobStore.Job job, StageImportStore.State state, UserIdentity identity,
                              ExecutionAnchor owner, boolean allowSubmission) {
        var plan = StageImportRows.plan(state.manifest(), state.verified(), state.joinedSources(),
                job.submission().destination().target());
        // A storage copy may be long-running while unrelated writes advance the same table.
        // Capture base only before the first immutable child binding; never rebase an admitted child.
        var binding = state.writeBinding().orElseGet(() ->
                binding(job.submission(), plan, authority.currentBaseVersion(job.submission())));
        var frozen = imports.bindWrite(state.manifest().importId(), state.manifest().sha256(), binding,
                identity, owner);
        var bound = preparation.confirmed(frozen, identity, owner);
        // Cancellation can race the freeze. Never create a child after the durable intent is visible.
        boolean allowed = allowSubmission && jobs.allowChildSubmission(job.submission().importId(), owner);
        var published = child.advance(bound, binding, plan, current(job.submission()), owner, allowed);
        if (published.isPresent()) {
            imports.publish(state.manifest().importId(), state.manifest().sha256(), published.orElseThrow(),
                    current(job.submission()), owner);
            finish(job, StageImportTerminal.PUBLISHED, owner);
        } else if (child.terminalFailure(state.manifest(), binding)) {
            // V160 independently requires actual unpublished terminal and physical drain.
            imports.abort(state.manifest().importId(), state.manifest().sha256(), current(job.submission()), owner);
            finish(job, StageImportTerminal.ABORTED, owner);
        }
    }

    private void cancelOwned(StageImportJobStore.Job job, StageImportStore.State state, UserIdentity identity,
                             ExecutionAnchor owner) {
        if (state.writeBinding().isPresent()) {
            child.requestCancellation(state.writeBinding().orElseThrow());
            var plan = StageImportRows.plan(state.manifest(), state.verified(), state.joinedSources(),
                    job.submission().destination().target());
            var publication = child.advance(state, state.writeBinding().orElseThrow(), plan,
                    current(job.submission()), owner, false);
            if (publication.isPresent()) {
                imports.publish(state.manifest().importId(), state.manifest().sha256(),
                        publication.orElseThrow(), current(job.submission()), owner);
                finish(job, StageImportTerminal.PUBLISHED, owner);
                return;
            }
        }
        imports.abort(state.manifest().importId(), state.manifest().sha256(), identity, owner);
        finish(job, StageImportTerminal.ABORTED, owner);
    }

    private void finish(StageImportJobStore.Job job, StageImportTerminal terminal, ExecutionAnchor owner) {
        jobs.finish(job.submission().importId(), terminal, owner);
        ownership.release(owner);
    }

    private static StageImportStore.StageWriteIntent binding(StageImportJobStore.Submission submission,
                                                         StageImportRows.Plan plan, long baseVersion) {
        var target = submission.destination();
        return new StageImportStore.StageWriteIntent(plan.childExecutionId(), target.tableId(),
                target.target().catalog(), target.target().schema(), target.target().table(),
                target.target().fileColumn(),
                target.physicalTableId(),
                target.catalogIncarnation(), target.catalogRevision(), baseVersion,
                plan.rowManifestSha256(), plan.sqlSha256(), plan.expectedRows());
    }

    private UserIdentity current(StageImportJobStore.Submission submission) {
        requireMode(submission);
        exactWriteHandoff.ifPresent(handoff -> handoff.requireDestination(submission));
        UserIdentity identity = authority.current(submission);
        if (identity == null || !submission.principal().equals(identity.principal()) || !identity.groups().isEmpty()) {
            throw new AccessDeniedException("Stage requires current durable principal authority");
        }
        return identity;
    }

    private void requireMode(StageImportJobStore.Submission submission) {
        if (submission.publicationMode() != publicationMode) {
            throw new AccessDeniedException("Stage publication mode differs from its installed host");
        }
    }

    private void requireQualifiedTerminal(StageImportJobStore.Job job) {
        if (!governedImport() && exactWriteHandoff.isEmpty()
                && job.terminal().filter(value -> value == StageImportTerminal.PUBLISHED)
                .isPresent()) {
            throw new IllegalStateException("Private Stage has no qualified publication");
        }
    }

    private void requirePublic() {
        if (!publicImportEnabled()) throw new AccessDeniedException("Private exact Stage has no public import entry");
    }

    private StageImportJobStore.Job required(UUID id, String tenantId, UserIdentity authenticated) {
        return jobs.find(id, tenantId, authenticated.principal())
                .orElseThrow(() -> new AccessDeniedException("Unknown Stage import"));
    }

    private static Status status(StageImportJobStore.Job job) {
        String state = job.terminal().map(Enum::name).orElseGet(() -> job.cancelRequested()
                ? "CANCEL_REQUESTED" : job.childSubmissionStarted() ? "WRITING"
                : job.manifest().isPresent() ? "PREPARING" : "DISCOVERING");
        String failure = job.terminal().isPresent() ? job.failureCode() : null;
        if (job.terminal().filter(value -> value == StageImportTerminal.ABORTED).isPresent()
                && !job.cancelRequested()) {
            state = "FAILED";
            if (failure == null) failure = "STAGE_CHILD_WRITE_FAILED";
        }
        var submission = job.submission();
        var request = new StageImportRequest(submission.importId(), submission.stageId(),
                UUID.fromString(submission.destination().tableId()), submission.selection());
        return new Status(submission.importId(), state, submission.relativePaths().size(),
                job.discovered().size(), job.manifest().map(StageImportManifest::sha256).orElse(null), failure,
                request.requestSha256());
    }
}
