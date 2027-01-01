package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest.Source;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.metastore.client.StageImportAuthorityClient.Head;
import org.pangrova.metastore.client.StageImportAuthorityClient.Step;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportPublication;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.persistence.file.api.importing.enums.StoredStageSourcePhase;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

/** Original requests, bounded work selection and discovery all use one enrolled Meta authority. */
final class MetaStageImportJobs implements StageImportJobStore {
    private static final int PAGE = 8;
    private final MetaStageImportIntents requests;
    private final Delivery publication;
    private final long[][] cursors = new long[StagePublicationMode.values().length][2];

    /** Only the physical owner may attest child admission, copy progress and post-seal terminal outcomes. */
    interface Delivery extends StageImportPublication {
        Optional<SourcePage> sources(Job sealed, int offset, int limit);
        boolean allowChildSubmission(Job sealed, ExecutionAnchor anchor);
        Job finish(Job sealed, StageImportTerminal terminal, ExecutionAnchor anchor);
    }

    MetaStageImportJobs(MetaStageImportIntents requests, Delivery publication) {
        this.requests = Objects.requireNonNull(requests);
        this.publication = Objects.requireNonNull(publication);
    }

    @Override
    public Job submit(Submission submission, UserIdentity identity) {
        return requests.submit(submission, identity);
    }

    @Override
    public Optional<Job> find(UUID id, String tenant, String principal) {
        return requests.find(id, tenant, principal);
    }

    @Override
    public Job cancel(UUID id, String tenant, UserIdentity identity) {
        return requests.cancel(id, tenant, identity);
    }

    private static Job checked(Job original, Job result) {
        if (!original.submission().equals(result.submission()) || !original.discovered().equals(result.discovered())
                || !original.manifest().equals(result.manifest())
                || original.cancelRequested() && !result.cancelRequested()) {
            throw new IllegalStateException("Stage publication differs from the sealed original");
        }
        return result;
    }

    @Override
    public List<UUID> runnable(StagePublicationMode mode, int limit) {
        return runnable(mode, limit, false);
    }

    @Override
    public synchronized List<UUID> runnable(StagePublicationMode mode, int limit, boolean includeFrozenWrites) {
        if (limit <= 0 || limit > 256) throw new IllegalArgumentException("Invalid Stage poll size");
        if (includeFrozenWrites && mode != StagePublicationMode.EXACT_VERSIONED) {
            throw new IllegalArgumentException("Frozen Stage jobs require an exact host");
        }
        var cursor = cursors[mode.ordinal()];
        int index = includeFrozenWrites ? 1 : 0;
        var page = requests.pending(mode == StagePublicationMode.EXACT_VERSIONED, includeFrozenWrites,
                cursor[index], Math.min(limit, PAGE));
        cursor[index] = page.next();
        return page.ids();
    }

    @Override
    public Job owned(UUID id, ExecutionAnchor anchor) {
        return requests.owned(id, anchor).job();
    }

    @Override
    public PollState poll(UUID id, ExecutionAnchor anchor) {
        var row = requests.discovery(id, anchor);
        var cursor = row.position();
        if (cursor.settled()) return owned(id, anchor);
        var paths = row.submission().relativePaths();
        Optional<String> next = cursor.cancelled() || cursor.ordinal() == paths.size()
                ? Optional.empty() : Optional.of(paths.get(cursor.ordinal()));
        return new DiscoveryStep(row.submission(), next, cursor.cancelled());
    }

    @Override
    public Optional<SourcePage> sources(UUID id, String tenant, String principal, int offset, int limit) {
        StageImportJobStore.requirePage(offset, limit);
        return requests.find(id, tenant, principal).flatMap(job -> {
            if (job.manifest().isPresent()) {
                var page = publication.sources(job, offset, limit);
                page.ifPresent(p -> {
                    checked(job, p.job());
                    if (p.offset() != offset || p.sources().size() > limit) {
                        throw new IllegalStateException("Stage source range differs");
                    }
                });
                return page;
            }
            var paths = job.submission().relativePaths();
            var observations = new ArrayList<SourceObservation>();
            for (int n = offset; n < Math.min(offset + limit, paths.size()); n++) {
                String path = paths.get(n);
                if (n < job.discovered().size()) {
                    var source = job.discovered().get(n);
                    observations.add(new SourceObservation(n, path, StoredStageSourcePhase.DISCOVERED,
                            source.sha256(), source.sizeBytes(), null, null, null));
                } else {
                    observations.add(new SourceObservation(n, path, StoredStageSourcePhase.DISCOVERY_PENDING,
                            null, null, null, null, job.discoveryFailure(path)));
                }
            }
            return Optional.of(new SourcePage(job, offset, observations));
        });
    }

    @Override
    public void checkpointDiscovery(UUID id, Source source, ExecutionAnchor anchor, Runnable reauthorize) {
        observe(id, source.relativePath(), new Head(source.immutableVersion(), source.etag(), source.sizeBytes()),
                anchor, Step.OBSERVE, reauthorize);
    }

    private void observe(UUID id, String path, Head head, ExecutionAnchor anchor, Step step, Runnable reauthorize) {
        var row = requests.discovery(id, anchor);
        var paths = row.submission().relativePaths();
        int next = row.position().ordinal();
        if (next >= paths.size() || !paths.get(next).equals(path)) {
            throw new IllegalStateException("Stage HEAD does not match the next undiscovered source");
        }
        reauthorize.run();
        requests.checkpoint(row, anchor, step, head);
    }

    @Override
    public Job discover(UUID id, Source source, ExecutionAnchor anchor) {
        checkpointDiscovery(id, source, anchor, () -> requests.owned(id, anchor));
        return owned(id, anchor);
    }

    @Override
    public Job rejectDiscovery(UUID id, FileStat observed, ExecutionAnchor anchor) {
        return rejectDiscovery(id, observed, anchor, () -> requests.owned(id, anchor));
    }

    @Override
    public Job rejectDiscovery(UUID id, FileStat observed, ExecutionAnchor anchor, Runnable reauthorize) {
        observe(id, observed.path(), new Head(observed.immutableVersionId(), observed.etag(), observed.size()),
                anchor, Step.REJECT, reauthorize);
        return owned(id, anchor);
    }

    @Override
    public Job sealDiscovery(UUID id, ExecutionAnchor anchor) {
        return sealDiscovery(id, anchor, () -> requests.owned(id, anchor));
    }

    @Override
    public Job sealDiscovery(UUID id, ExecutionAnchor anchor, Runnable reauthorize) {
        var row = requests.owned(id, anchor);
        reauthorize.run();
        if (row.job().manifest().isPresent()) return row.job();
        requests.advance(row, anchor, Step.SEAL, null);
        var sealed = requests.owned(id, anchor).job();
        if (sealed.manifest().isEmpty()) throw new IllegalStateException("Stage seal is unconfirmed");
        return sealed;
    }

    @Override
    public boolean allowChildSubmission(UUID id, ExecutionAnchor anchor) {
        var job = requests.owned(id, anchor).job();
        return job.manifest().isPresent() && !job.cancelRequested() && publication.allowChildSubmission(job, anchor);
    }

    @Override
    public Job finish(UUID id, StageImportTerminal terminal, ExecutionAnchor anchor) {
        var row = requests.owned(id, anchor);
        var job = row.job();
        if (job.terminal().filter(terminal::equals).isPresent()) return job;
        if (job.manifest().isPresent()) {
            var result = checked(job, publication.finish(job, terminal, anchor));
            if (result.terminal().filter(terminal::equals).isEmpty()) {
                throw new IllegalStateException("Stage terminal lacks matching publication evidence");
            }
            return result;
        }
        if (!job.cancelRequested() || terminal != StageImportTerminal.ABORTED) {
            throw new IllegalStateException("An unsealed Stage job cannot publish");
        }
        requests.advance(row, anchor, Step.ABORT_CANCELLED, null);
        var stopped = requests.owned(id, anchor).job();
        if (stopped.terminal().filter(terminal::equals).isEmpty()) {
            throw new IllegalStateException("Stage cancellation is unconfirmed");
        }
        return stopped;
    }

    @Override
    public void defer(UUID id, ExecutionAnchor anchor) {
        requests.advance(requests.owned(id, anchor), anchor, Step.DEFER, null);
    }

    @Override
    public int expireUnsealedIntakes(int limit) {
        return requests.intake().expire(limit);
    }

    @Override
    public IntakeReceipt intake(Submission submission, IntakePage page, Runnable reauthorize) {
        return requests.intake().append(submission, page, reauthorize);
    }

    @Override
    public Job sealIntake(UUID id, String tenant, String principal, Consumer<Submission> reauthorize) {
        return requests.intake().activate(id, tenant, principal, reauthorize);
    }
}
