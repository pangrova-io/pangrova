package org.pangrova.persistence.file.api.importing;

import org.pangrova.persistence.file.api.importing.enums.StoredStageSourcePhase;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.common.enums.StageSourceSelectionMode;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.RelativeObjectPath;
import org.pangrova.common.enums.StageDiscoveryFailureCode;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Durable public Stage import intent and immutable per-path discovery checkpoint. */
@Experimental
public interface StageImportJobStore {
    /** Expires only unsealed, undispatched drafts. No file deletion or publication may be issued. */
    int expireUnsealedIntakes(int limit);

    /** Submit once, or return only an identical previously accepted intent. */
    Job submit(Submission submission, UserIdentity identity);
    /** Resolve only the submitting tenant and principal; callers revalidate current access. */
    Optional<Job> find(UUID importId, String tenantId, String principal);
    /** A bounded page of positive observations from one consistent metadata snapshot; no execution admission. */
    Optional<SourcePage> sources(UUID importId, String tenantId, String principal, int offset, int limit);
    /** Persist cancellation intent; it is not proof of physical drain. */
    Job cancel(UUID importId, String tenantId, UserIdentity identity);
    /** Bounded durable runnable jobs; ownership comes from the existing execution authority. */
    List<UUID> runnable(StagePublicationMode mode, int limit);
    /** Uses the existing queue for frozen rows only on a separately installed exact write owner. */
    default List<UUID> runnable(StagePublicationMode mode, int limit, boolean includeFrozenWrites) {
        if (includeFrozenWrites) throw new IllegalStateException("Stage job store cannot schedule frozen writes");
        return runnable(mode, limit);
    }
    /** Read exact job under a current parent anchor. */
    Job owned(UUID importId, ExecutionAnchor anchor);
    /** One fenced polling view. Unsealed jobs do not need the previous positive discovery receipts. */
    PollState poll(UUID importId, ExecutionAnchor anchor);

    sealed interface PollState permits DiscoveryStep, Job {}

    /** One original discovery decision; a missing path means the complete roster still needs sealing. */
    record DiscoveryStep(Submission submission, Optional<String> nextPath, boolean cancelRequested)
            implements PollState {
        public DiscoveryStep {
            Objects.requireNonNull(submission);
            Objects.requireNonNull(nextPath);
            nextPath.ifPresent(submission.selection()::requireSource);
            if (cancelRequested && nextPath.isPresent()) {
                throw new IllegalArgumentException("Cancelled Stage discovery cannot select new work");
            }
        }
    }

    /** Record the exact HEAD checkpoint without projecting the entire previous discovery roster. */
    void checkpointDiscovery(UUID importId, StageImportManifest.Source source, ExecutionAnchor anchor,
            Runnable reauthorize);

    /** Persist a single exact HEAD result without replacing an earlier checkpoint. */
    Job discover(UUID importId, StageImportManifest.Source source, ExecutionAnchor anchor);
    /** Enrollment-time authorization evaluated inside the PostgreSQL checkpoint fence. */
    default Job discover(UUID importId, StageImportManifest.Source source, ExecutionAnchor anchor,
            Runnable reauthorize) {
        reauthorize.run();
        return discover(importId, source, anchor);
    }
    /** Retains a successful HEAD that cannot satisfy immutable source discovery before any physical work. */
    Job rejectDiscovery(UUID importId, FileStat observed, ExecutionAnchor anchor);
    /** Rejects an observed candidate only while the same original subject is authorized. */
    default Job rejectDiscovery(UUID importId, FileStat observed, ExecutionAnchor anchor, Runnable reauthorize) {
        reauthorize.run();
        return rejectDiscovery(importId, observed, anchor);
    }
    /** Freeze discovery time and immutable manifest before V160 seal. */
    Job sealDiscovery(UUID importId, ExecutionAnchor anchor);
    /** Freezes the root only under original checkpoint ownership and current authority. */
    default Job sealDiscovery(UUID importId, ExecutionAnchor anchor, Runnable reauthorize) {
        reauthorize.run();
        return sealDiscovery(importId, anchor);
    }
    /** Durably reserves exact bound child submission only while cancellation is absent. */
    boolean allowChildSubmission(UUID importId, ExecutionAnchor anchor);
    /** Records an authoritative terminal barrier, not a caller's success guess. */
    Job finish(UUID importId, StageImportTerminal terminal, ExecutionAnchor anchor);
    /** Defer a temporarily blocked job without losing its immutable progress. */
    void defer(UUID importId, ExecutionAnchor anchor);

    /** One bounded contribution to the same Stage intake owner, not a verified provider observation. */
    record IntakePage(int ordinal, int sourceCount, String selectionSha256, StageSourceSelection selection) {
        public IntakePage {
            Sha256Digests.requireSha256(selectionSha256, "Stage intake selection");
            Objects.requireNonNull(selection);
            if (sourceCount < 1 || sourceCount > StageImportManifest.MAX_SOURCES
                    || ordinal < 0 || ordinal >= (sourceCount + MAX_PAGE_SOURCES - 1) / MAX_PAGE_SOURCES
                    || selection.sources().size()
                            != Math.min(MAX_PAGE_SOURCES, sourceCount - ordinal * MAX_PAGE_SOURCES)) {
                throw new IllegalArgumentException("Invalid Stage intake page");
            }
        }
    }

    /** Logical bounded progress, deliberately excluding source versions, paths and Worker credentials. */
    record IntakeReceipt(UUID importId, int pagesReceived, int pagesExpected, boolean sealed) {}

    /** Reserves the original import ID or appends an exact page, under current authority. */
    default IntakeReceipt intake(Submission submission, IntakePage page, Runnable reauthorize) {
        throw new IllegalStateException("Stage intake is not available");
    }

    /** Atomically replaces the unsealed draft with the original canonical Stage submission. */
    default Job sealIntake(UUID importId, String tenantId, String principal,
            java.util.function.Consumer<Submission> reauthorize) {
        throw new IllegalStateException("Stage intake is not available");
    }

    int MAX_PAGE_SOURCES = 128;

    static void requirePage(int offset, int limit) {
        if (offset < 0 || offset > StageImportManifest.MAX_SOURCES || limit < 1 || limit > MAX_PAGE_SOURCES) {
            throw new IllegalArgumentException("Invalid Stage source page bounds");
        }
    }

    /** Only logical source metadata; never a physical URI, provider version, grant or bearer. */
    record SourceObservation(int ordinal, String relativePath, StoredStageSourcePhase phase,
            String sourceSha256, Long sizeBytes, String contentSha256, String mimeType,
            StageDiscoveryFailureCode discoveryFailureCode) {
        public SourceObservation {
            if (ordinal < 0 || ordinal >= StageImportManifest.MAX_SOURCES) {
                throw new IllegalArgumentException("Invalid Stage source ordinal");
            }
            RelativeObjectPath.require(relativePath);
            Objects.requireNonNull(phase);
            requireDiscovery(phase, sourceSha256, sizeBytes, discoveryFailureCode);
            requireContent(phase, contentSha256, mimeType);
        }

        private static void requireDiscovery(StoredStageSourcePhase phase, String digest, Long size,
                StageDiscoveryFailureCode rejection) {
            boolean discovered = phase != StoredStageSourcePhase.DISCOVERY_PENDING;
            if (discovered && rejection != null) {
                throw new IllegalArgumentException("A discovered source cannot have a discovery rejection");
            }
            if (discovered ? !Sha256Digests.isSha256Hex(digest) || size == null || size < 0
                    : digest != null || size != null) {
                throw new IllegalArgumentException("Stage source metadata differs from its discovery checkpoint");
            }
        }

        private static void requireContent(StoredStageSourcePhase phase, String digest, String type) {
            boolean verified = phase == StoredStageSourcePhase.VERIFIED || phase == StoredStageSourcePhase.JOINED
                    || phase == StoredStageSourcePhase.PUBLISHED;
            if (verified ? !Sha256Digests.isSha256Hex(digest) || type == null || type.isBlank()
                    : digest != null || type != null) {
                throw new IllegalArgumentException("Stage content metadata requires verified bytes");
            }
        }
    }

    record SourcePage(Job job, int offset, List<SourceObservation> sources) {
        public SourcePage {
            Objects.requireNonNull(job);
            sources = List.copyOf(sources);
            var paths = job.submission().relativePaths();
            int total = paths.size();
            if (offset < 0 || offset > total || sources.size() > MAX_PAGE_SOURCES
                    || sources.size() > total - offset || sources.isEmpty() && offset != total) {
                throw new IllegalArgumentException("Invalid Stage source page");
            }
            boolean published = job.terminal().filter(value -> value == StageImportTerminal.PUBLISHED).isPresent();
            for (int index = 0; index < sources.size(); index++) {
                var entry = sources.get(index);
                int ordinal = offset + index;
                if (entry.ordinal() != ordinal || !entry.relativePath().equals(paths.get(ordinal))
                        || (entry.phase() == StoredStageSourcePhase.PUBLISHED) != published
                        || !Objects.equals(entry.discoveryFailureCode(), job.discoveryFailure(entry.relativePath()))) {
                    throw new IllegalArgumentException("Stage source page differs from its exact job observation");
                }
            }
        }

        @Override
        public List<SourceObservation> sources() { return List.copyOf(sources); }

        public Integer nextOffset() {
            int next = offset + sources.size();
            return next == job.submission().relativePaths().size() ? null : next;
        }
    }

    record Destination(String tableId, StageImportRows.Target target, String physicalTableId,
                       String catalogIncarnation, long catalogRevision, long baseVersion) {
        public Destination {
            Objects.requireNonNull(target);
            for (String value : List.of(tableId, physicalTableId, catalogIncarnation)) requireText(value);
            if (catalogRevision <= 0 || baseVersion < 0) throw new IllegalArgumentException("Invalid Stage target");
        }
    }

    /** Persist only current immutable scope, never credentials, bearer tokens or login claims. */
    record Submission(UUID importId, String tenantId, String principal, UUID stageId, Instant stageRevision,
                      String profileName, UUID profileIncarnation, long profileRevision,
                      Destination destination, String backendSha256, StagePublicationMode publicationMode,
                      StageSourceSelection selection) {
        public Submission {
            Objects.requireNonNull(importId);
            Objects.requireNonNull(stageId);
            Objects.requireNonNull(stageRevision);
            Objects.requireNonNull(profileIncarnation);
            Objects.requireNonNull(destination);
            for (String value : List.of(tenantId, principal, profileName)) requireText(value);
            if (profileRevision <= 0 || !Sha256Digests.isSha256Hex(backendSha256)) {
                throw new IllegalArgumentException("Invalid Stage storage scope");
            }
            Objects.requireNonNull(selection, "Stage source selection");
            Objects.requireNonNull(publicationMode, "Stage destination publication mode");
        }

        /** Derived execution view; the durable selection is the sole source of request identity. */
        public List<String> relativePaths() { return selection.relativePaths(); }

        public Optional<StageSourceSelection.Source> expectation(String path) {
            var requested = selection.requireSource(path);
            return selection.mode() == StageSourceSelectionMode.EXPECTED_EXACT
                    ? Optional.of(requested) : Optional.empty();
        }

        /** Checks the caller's requested precondition, never establishes observed identity. */
        public boolean matchesExpectedSource(StageImportManifest.Source observed) {
            return expectation(observed.relativePath()).map(expected ->
                    expected.immutableVersionId().equals(observed.immutableVersion())
                            && expected.sizeBytes().longValue() == observed.sizeBytes()).orElse(true);
        }

        /** Reuses the exact authorized import header while sealing its complete canonical selection. */
        public Submission withSelection(StageSourceSelection sources) {
            return new Submission(importId, tenantId, principal, stageId, stageRevision, profileName,
                    profileIncarnation, profileRevision, destination, backendSha256, publicationMode, sources);
        }

        public String executionId() { return "stage-import:" + importId; }

        /** Freezes the complete exact discovery set without substituting source paths. */
        public StageImportManifest manifest(Instant discoveredAt, List<StageImportManifest.Source> sources) {
            if (!sources.stream().map(StageImportManifest.Source::relativePath).sorted().toList()
                    .equals(relativePaths())) {
                throw new IllegalArgumentException("Discovery does not cover the exact explicit paths");
            }
            if (!sources.stream().allMatch(this::matchesExpectedSource)) {
                throw new IllegalArgumentException("Stage discovery differs from the original source selection");
            }
            return new StageImportManifest(importId, tenantId, principal, executionId(), stageId, stageRevision,
                    profileName, profileIncarnation, profileRevision, destination.tableId(), backendSha256,
                    publicationMode, discoveredAt, sources);
        }
    }

    /** A job's failure is one evidence category, never inferred from unattempted source rows. */
    sealed interface Failure permits ChildFailure, DiscoveryFailure {
        String code();
    }

    record ChildFailure(String code) implements Failure {
        public ChildFailure {
            if (code == null || !code.matches("[A-Za-z0-9_.-]{1,128}") || StageDiscoveryFailureCode.matches(code)) {
                throw new IllegalArgumentException("Invalid Stage child failure code");
            }
        }
    }

    /** Only the logical rejected path and fixed reason are exposed to the observation layer. */
    record DiscoveryFailure(String relativePath, StageDiscoveryFailureCode failureCode) implements Failure {
        public DiscoveryFailure {
            RelativeObjectPath.require(relativePath);
            Objects.requireNonNull(failureCode);
        }

        @Override
        public String code() { return failureCode.name(); }
    }

    record Job(Submission submission, List<StageImportManifest.Source> discovered,
               Optional<StageImportManifest> manifest, boolean cancelRequested, boolean childSubmissionStarted,
               Optional<StageImportTerminal> terminal, Failure failure) implements PollState {
        public Job(Submission submission, List<StageImportManifest.Source> discovered,
                Optional<StageImportManifest> manifest, boolean cancelRequested, boolean childSubmissionStarted,
                Optional<StageImportTerminal> terminal) {
            this(submission, discovered, manifest, cancelRequested, childSubmissionStarted, terminal, null);
        }

        public Job {
            Objects.requireNonNull(submission);
            discovered = List.copyOf(discovered);
            Objects.requireNonNull(manifest);
            Objects.requireNonNull(terminal);
            if (failure instanceof DiscoveryFailure rejection) {
                if (terminal.orElse(null) != StageImportTerminal.ABORTED || cancelRequested || childSubmissionStarted
                        || manifest.isPresent() || !submission.relativePaths().contains(rejection.relativePath())
                        || (rejection.failureCode()
                                != StageDiscoveryFailureCode.STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE
                                && submission.expectation(rejection.relativePath()).isEmpty())
                        || discovered.stream().anyMatch(source ->
                                source.relativePath().equals(rejection.relativePath()))) {
                    throw new IllegalArgumentException("Stage rejection differs from the original undiscovered source");
                }
            }
        }

        /** Existing job-level status is a projection of the same exact failure evidence. */
        public String failureCode() { return failure == null ? null : failure.code(); }

        public StageDiscoveryFailureCode discoveryFailure(String path) {
            return failure instanceof DiscoveryFailure rejection && rejection.relativePath().equals(path)
                    ? rejection.failureCode() : null;
        }
    }

    private static void requireText(String value) {
        if (value == null || value.isBlank() || value.length() > StageImportManifest.MAX_SOURCES) {
            throw new IllegalArgumentException("Invalid Stage job identity");
        }
    }
}
