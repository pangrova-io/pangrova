package org.pangrova.persistence.file.api.importing;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Durable public Stage import intent and immutable per-path discovery checkpoint. */
@Experimental
public interface StageImportJobStore {
    /** Submit once, or return only an identical previously accepted intent. */
    Job submit(Submission submission, UserIdentity identity);
    /** Resolve only the submitting tenant and principal; callers revalidate current access. */
    Optional<Job> find(UUID importId, String tenantId, String principal);
    /** Persist cancellation intent; it is not proof of physical drain. */
    Job cancel(UUID importId, String tenantId, UserIdentity identity);
    /** Bounded durable runnable jobs; ownership comes from the existing execution authority. */
    List<UUID> runnable(int limit);
    /** Read exact job under a current parent anchor. */
    Job owned(UUID importId, ExecutionAnchor anchor);
    /** Persist a single exact HEAD result without replacing an earlier checkpoint. */
    Job discover(UUID importId, StageImportManifest.Source source, ExecutionAnchor anchor);
    /** Freeze discovery time and immutable manifest before V160 seal. */
    Job sealDiscovery(UUID importId, ExecutionAnchor anchor);
    /** Durably reserves exact bound child submission only while cancellation is absent. */
    boolean allowChildSubmission(UUID importId, ExecutionAnchor anchor);
    /** Records an authoritative terminal barrier, not a caller's success guess. */
    Job finish(UUID importId, Terminal terminal, ExecutionAnchor anchor);
    /** Defer a temporarily blocked job without losing its immutable progress. */
    void defer(UUID importId, ExecutionAnchor anchor);

    enum Terminal { PUBLISHED, ABORTED }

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
                      Destination destination, String backendSha256, List<String> relativePaths) {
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
            if (relativePaths.isEmpty() || relativePaths.size() > StageImportManifest.MAX_SOURCES) {
                throw new IllegalArgumentException("Stage import needs distinct bounded explicit paths");
            }
            var sortedPaths = new ArrayList<>(relativePaths);
            sortedPaths.sort(String::compareTo);
            relativePaths = List.copyOf(sortedPaths);
            if (relativePaths.stream().distinct().count() != relativePaths.size()) {
                throw new IllegalArgumentException("Stage import needs distinct bounded explicit paths");
            }
            relativePaths.forEach(StageImportManifest::requirePath);
        }

        /** The durable intent never lends a caller a mutable view of its canonical path set. */
        @Override
        public List<String> relativePaths() { return List.copyOf(relativePaths); }

        public String executionId() { return "stage-import:" + importId; }

        /** Freezes the complete exact discovery set without substituting source paths. */
        public StageImportManifest manifest(Instant discoveredAt, List<StageImportManifest.Source> sources) {
            if (!sources.stream().map(StageImportManifest.Source::relativePath).sorted().toList()
                    .equals(relativePaths)) {
                throw new IllegalArgumentException("Discovery does not cover the exact explicit paths");
            }
            return new StageImportManifest(importId, tenantId, principal, executionId(), stageId, stageRevision,
                    profileName, profileIncarnation, profileRevision, destination.tableId(), backendSha256,
                    discoveredAt, sources);
        }
    }

    record Job(Submission submission, List<StageImportManifest.Source> discovered,
               Optional<StageImportManifest> manifest, boolean cancelRequested, boolean childSubmissionStarted,
               Optional<Terminal> terminal, String failureCode) {
        public Job(Submission submission, List<StageImportManifest.Source> discovered,
                Optional<StageImportManifest> manifest, boolean cancelRequested, boolean childSubmissionStarted,
                Optional<Terminal> terminal) {
            this(submission, discovered, manifest, cancelRequested, childSubmissionStarted, terminal, null);
        }

        public Job {
            Objects.requireNonNull(submission);
            discovered = List.copyOf(discovered);
            Objects.requireNonNull(manifest);
            Objects.requireNonNull(terminal);
        }
    }

    private static void requireText(String value) {
        if (value == null || value.isBlank() || value.length() > StageImportManifest.MAX_SOURCES) {
            throw new IllegalArgumentException("Invalid Stage job identity");
        }
    }
}
