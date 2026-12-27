package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.api.access.FileAccessGrant;
import org.pangrova.file.api.access.StageObjectRetention;
import org.pangrova.file.worker.WorkerFileClient;
import org.pangrova.security.api.identity.UserIdentity;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.function.BiFunction;

/** Verifies every external member through the original Stage authorization and Worker I/O owner. */
public final class DatasetExternalMediaProofs {
    private final FileSpaceAccessService fileAccess;
    private final BiFunction<FileAccessGrant, StageObjectRetention.Challenge, StageObjectRetention.Proof> retain;
    private final StageRetentionWindowReader readWindow;
    private final java.util.function.Consumer<FileAccessGrant> requireCurrentWindowGrant;
    private final DatasetMediaRangeCache rangeCache;

    /** Binds authorization and both narrow operations to the original Worker file client. */
    public DatasetExternalMediaProofs(FileSpaceAccessService fileAccess, WorkerFileClient workers) {
        this(fileAccess, workers, new DatasetMediaRangeCache());
    }

    /** Current per-member checks do not qualify a witness for reuse or terminal publication. */
    void requirePublicationOrder(TrainingDatasetLifecycleStore lifecycle) {
        fileAccess.requirePublicationOrder(lifecycle.authorizationPublication());
    }

    /** Explicit deployment replica type; local test/reference storage is not a deployment option. */
    public enum ReplicaProfile { JUICEFS, ALLUXIO }

    /** Deployment factory for the one original cache and the exact original Worker authority. */
    public static DatasetExternalMediaProofs configured(FileSpaceAccessService fileAccess, WorkerFileClient workers,
            ReplicaProfile replicaProfile, Path privateRoot) throws IOException {
        var profile = switch (Objects.requireNonNull(replicaProfile)) {
            case JUICEFS -> ReadOnlyReplicaMediaRangeBackend.Profile.JUICEFS;
            case ALLUXIO -> ReadOnlyReplicaMediaRangeBackend.Profile.ALLUXIO;
        };
        var backend = new ReadOnlyReplicaMediaRangeBackend(Objects.requireNonNull(privateRoot), profile);
        return new DatasetExternalMediaProofs(fileAccess, workers, new DatasetMediaRangeCache(System::nanoTime,
                DatasetMediaRangeCache.TOTAL_BYTES, DatasetMediaRangeCache.TENANT_BYTES, backend));
    }

    DatasetExternalMediaProofs(FileSpaceAccessService fileAccess, WorkerFileClient workers,
            DatasetMediaRangeCache rangeCache) {
        this.rangeCache = Objects.requireNonNull(rangeCache);
        this.fileAccess = Objects.requireNonNull(fileAccess);
        var worker = Objects.requireNonNull(workers);
        this.retain = worker::requireRetention;
        this.readWindow = worker::readRetentionWindow;
        this.requireCurrentWindowGrant = worker::requireCurrentRetentionWindowGrant;
    }

    StageObjectRetention.JoinedWindow read(UserIdentity subject, String tenant,
            DatasetExternalMediaManifest.DeclaredMember declared, DatasetExternalMediaManifest.Member retained,
            Instant horizon, StageObjectRetention.Window window, Runnable requireCurrent) {
        return read(subject, tenant, declared, retained, horizon, horizon, window, requireCurrent, null);
    }

    private StageObjectRetention.JoinedWindow read(UserIdentity subject, String tenant,
            DatasetExternalMediaManifest.DeclaredMember declared, DatasetExternalMediaManifest.Member retained,
            Instant horizon, Instant ownerDeadline, StageObjectRetention.Window window, Runnable requireCurrent,
            DatasetMediaRangeCache.Identity identity) {
        if (!declared.prove(retained.object(), retained.objectSha256(), retained.retainedUntil()).equals(retained)) {
            throw new IllegalArgumentException("Retained media differs from the original Stage proof");
        }
        if (window.offset() < retained.offset() || window.offset() - retained.offset() > retained.length()
                || window.length() > retained.length() - (window.offset() - retained.offset())) {
            throw new IllegalArgumentException("Retained media request exceeds its admitted member interval");
        }
        var stage = scope(declared);
        var challenge = new StageObjectRetention.Challenge(retained.object(), retained.objectSha256(),
                horizon.toEpochMilli());
        requireCurrent.run();
        var grant = fileAccess.stageRetentionWindow(subject, tenant, stage, retained.path(), challenge, window,
                ownerDeadline);
        var cacheKey = identity == null ? null
                : new DatasetMediaRangeCache.Key(identity, stage, retained.memberId(), challenge, window);
        var lookup = cacheKey == null ? null : rangeCache.lookup(cacheKey);
        var cached = lookup == null ? null : lookup.bytes();
        if (cached == null && lookup != null && lookup.externalIo()) {
            // A slow expired/corrupt backing lookup cannot cause a Worker fetch after the
            // original live Stage/Dataset authority has changed. Never renew that grant.
            requireCurrentWindowAuthority(subject, tenant, stage, grant, requireCurrent);
        }
        var proof = cached == null ? readWindow.read(grant, challenge, window) : cached.require(challenge, window);
        requireCurrentWindowAuthority(subject, tenant, stage, grant, requireCurrent);
        if (cacheKey != null && cached == null) {
            // A backing write may outlive the original grant or current Stage/Dataset authority.
            // Recheck before indexing and returning bytes; failed admission discards only this replica.
            rangeCache.put(cacheKey, proof, () -> requireCurrentWindowGrant.accept(grant), () -> {
                fileAccess.requireCurrentRetentionStage(subject, tenant, stage);
                requireCurrent.run();
            });
        }
        return proof;
    }

    private void requireCurrentWindowAuthority(UserIdentity subject, String tenant,
            FileSpaceAccessService.StageHeadScope stage, FileAccessGrant grant, Runnable requireCurrent) {
        requireCurrentWindowGrant.accept(grant);
        fileAccess.requireCurrentRetentionStage(subject, tenant, stage);
        requireCurrent.run();
        requireCurrentWindowGrant.accept(grant);
    }

    List<DatasetExternalMediaWindowBatch.Part> readBatch(UserIdentity subject, String tenant,
            DatasetExternalMediaManifest.DeclaredMember declared, DatasetExternalMediaManifest.Member retained,
            Instant horizon, Instant ownerDeadline, List<DatasetExternalMediaWindowBatch.Request> requests,
            Runnable requireCurrent,
            DatasetMediaRangeCache.Identity identity) {
        if (identity != null && (!tenant.equals(identity.tenant())
                || !subject.principal().equals(identity.principal()))) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "External media cache identity differs from the original authorization subject");
        }
        var groups = DatasetExternalMediaWindowBatch.forMember(requests, retained.offset(), retained.length());
        var parts = new HashMap<String, DatasetExternalMediaWindowBatch.Part>();
        for (var group : groups) {
            var joined = read(subject, tenant, declared, retained, horizon, ownerDeadline, group.window(),
                    requireCurrent, identity);
            var originalBytes = joined.bytes();
            for (var request : group.original()) {
                var selected = request.window();
                int relative = Math.toIntExact(selected.offset() - group.window().offset());
                Objects.checkFromIndexSize(relative, selected.length(), originalBytes.length);
                byte[] bytes = Arrays.copyOfRange(originalBytes, relative, relative + selected.length());
                parts.put(request.requestId(), new DatasetExternalMediaWindowBatch.Part(request.requestId(),
                        selected.offset(), selected.length(), bytes, Sha256Digests.sha256Hex(bytes), "complete"));
            }
        }
        fileAccess.requireCurrentRetentionStage(subject, tenant, scope(declared));
        requireCurrent.run();
        return requests.stream().map(request -> Objects.requireNonNull(parts.get(request.requestId()))).toList();
    }

    /** Reopens only the selected partial members under their original Stage authorization. */
    DatasetMediaSliceDigests verifyQualitySliceDigests(UserIdentity subject, String tenant,
            DatasetExternalMediaManifest.Declaration declaration, DatasetExternalMediaManifest root,
            Runnable requireCurrent) {
        var originals = new HashMap<String, DatasetExternalMediaManifest.DeclaredMember>();
        declaration.members().forEach(member -> originals.put(member.memberId(), member));
        if (originals.size() != root.members().size()) {
            throw new IllegalArgumentException("Slice digest roster differs from original media declaration");
        }
        for (var retained : root.members()) {
            var declared = originals.get(retained.memberId());
            if (declared == null || !declared.prove(retained.object(), retained.objectSha256(),
                    retained.retainedUntil()).equals(retained)) {
                throw new IllegalArgumentException("Slice digest member differs from original retained media root");
            }
        }
        requireCurrent.run();
        requireCurrentStages(subject, tenant, declaration.members());
        var results = DatasetMediaSliceDigests.verify(root, (member, window) ->
                read(subject, tenant, originals.get(member.memberId()), member, root.retainThrough(),
                        window, requireCurrent));
        requireCurrentStages(subject, tenant, declaration.members());
        requireCurrent.run();
        return results;
    }

    void requireCurrentStages(UserIdentity subject, String tenant,
            java.util.List<DatasetExternalMediaManifest.DeclaredMember> declarations) {
        fileAccess.requireCurrentRetentionStages(subject, tenant,
                declarations.stream().map(DatasetExternalMediaProofs::scope).toList());
    }

    private static FileSpaceAccessService.StageHeadScope scope(DatasetExternalMediaManifest.DeclaredMember member) {
        return new FileSpaceAccessService.StageHeadScope(member.stageId(), member.stageRevision(),
                member.profileName(), member.profileIncarnation().toString(), member.profileRevision());
    }

    DatasetExternalMediaManifest prove(UserIdentity subject, String tenant,
            DatasetExternalMediaManifest.Declaration declaration,
            String definitionSha256, Instant retainThrough, Runnable requireOwner, Runnable requireCustody) {
        var inlineTargets = new java.util.HashSet<DatasetExternalMediaManifest.ProofTarget>();
        long inlineBytes = 0;
        boolean managedProbe = false;
        for (var member : declaration.members()) {
            if (requiresManagedRetentionProbe(declaration, member)) {
                managedProbe = true;
            } else if (inlineTargets.add(member.proofTarget())) {
                inlineBytes = Math.addExact(inlineBytes, member.object().sizeBytes());
            }
        }
        if (inlineBytes > DatasetExternalMediaManifest.MAX_TOTAL_PROOF_BYTES) {
            throw new IllegalArgumentException(
                    "External Dataset media declarations exceed the inline proof work budget");
        }
        if (managedProbe) {
            requireOwner.run();
            requireCustody.run();
        }
        var confirmed = new ArrayList<DatasetExternalMediaManifest.Member>();
        // A receipt is local to this authenticated publication and its one fixed horizon.
        var originals = new HashMap<DatasetExternalMediaManifest.ProofTarget, StageObjectRetention.Proof>();
        var managed = new HashMap<DatasetExternalMediaManifest.ProofTarget, StageObjectRetention.Proof>();
        for (var member : declaration.members()) {
            requireOwner.run();
            var scope = scope(member);
            var target = member.proofTarget();
            boolean managedCopy = requiresManagedRetentionProbe(declaration, member);
            var exactProofs = managedCopy ? managed : originals;
            var proof = exactProofs.get(target);
            if (proof == null) {
                long horizonMillis = retainThrough.toEpochMilli();
                if (managedCopy && Instant.ofEpochMilli(horizonMillis).isBefore(retainThrough)) {
                    horizonMillis = Math.addExact(horizonMillis, 1);
                }
                var challenge = new StageObjectRetention.Challenge(member.object(), member.objectSha256(),
                        horizonMillis);
                if (managedCopy) {
                    // The original selected write ledger has already supplied the whole SHA-256.
                    // Reuse the exact Worker window route to establish COMPLIANCE through this horizon.
                    var probe = new StageObjectRetention.Window(0, 1);
                    var grant = fileAccess.stageRetentionWindow(
                            subject, tenant, scope, member.path(), challenge, probe,
                            Instant.ofEpochMilli(horizonMillis));
                    readWindow.read(grant, challenge, probe).require(challenge, probe);
                    proof = new StageObjectRetention.Proof(challenge, challenge.retainThroughEpochMillis());
                } else {
                    var grant = fileAccess.stageRetentionProof(subject, tenant, scope, member.path(), challenge);
                    proof = retain.apply(grant, challenge);
                }
                exactProofs.put(target, proof);
            }
            // Revalidate after provider I/O and before admitting every independently selected clip.
            fileAccess.requireCurrentRetentionStage(subject, tenant, scope);
            requireOwner.run();
            confirmed.add(member.prove(proof.challenge().revision(), proof.challenge().contentSha256(),
                    Instant.ofEpochMilli(proof.retainedUntilEpochMillis())));
        }
        return new DatasetExternalMediaManifest(definitionSha256, retainThrough, confirmed);
    }

    private static boolean requiresManagedRetentionProbe(DatasetExternalMediaManifest.Declaration declaration,
            DatasetExternalMediaManifest.DeclaredMember member) {
        return member.object().sizeBytes() > StageObjectRetention.Challenge.MAX_INLINE_PROOF_BYTES
                && declaration.managedPublications().containsKey(member.memberId());
    }

    @FunctionalInterface
    private interface StageRetentionWindowReader {
        StageObjectRetention.JoinedWindow read(FileAccessGrant grant, StageObjectRetention.Challenge challenge,
                StageObjectRetention.Window window);
    }
}
