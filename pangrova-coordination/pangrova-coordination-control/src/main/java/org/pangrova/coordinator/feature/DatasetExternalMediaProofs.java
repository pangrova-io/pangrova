package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.api.access.FileAccessGrant;
import org.pangrova.file.api.access.StageObjectRetention;
import org.pangrova.file.worker.WorkerFileClient;
import org.pangrova.security.api.identity.UserIdentity;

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
    private final DatasetMediaRangeCache rangeCache = new DatasetMediaRangeCache();

    /** Binds authorization and both narrow operations to the original Worker file client. */
    public DatasetExternalMediaProofs(FileSpaceAccessService fileAccess, WorkerFileClient workers) {
        this.fileAccess = Objects.requireNonNull(fileAccess);
        var worker = Objects.requireNonNull(workers);
        this.retain = worker::requireRetention;
        this.readWindow = worker::readRetentionWindow;
    }

    StageObjectRetention.JoinedWindow read(UserIdentity subject, String tenant,
            DatasetExternalMediaManifest.DeclaredMember declared, DatasetExternalMediaManifest.Member retained,
            Instant horizon, StageObjectRetention.Window window, Runnable requireCurrent) {
        return read(subject, tenant, declared, retained, horizon, window, requireCurrent, null);
    }

    private StageObjectRetention.JoinedWindow read(UserIdentity subject, String tenant,
            DatasetExternalMediaManifest.DeclaredMember declared, DatasetExternalMediaManifest.Member retained,
            Instant horizon, StageObjectRetention.Window window, Runnable requireCurrent,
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
        var grant = fileAccess.stageRetentionWindow(subject, tenant, stage, retained.path(), challenge, window);
        var cacheKey = identity == null ? null
                : new DatasetMediaRangeCache.Key(identity, stage, retained.memberId(), challenge, window);
        var cached = cacheKey == null ? null : rangeCache.get(cacheKey);
        var proof = cached == null ? readWindow.read(grant, challenge, window) : cached.require(challenge, window);
        fileAccess.requireCurrentRetentionStage(subject, tenant, stage);
        requireCurrent.run();
        if (cacheKey != null && cached == null) {
            rangeCache.put(cacheKey, proof);
        }
        return proof;
    }

    List<DatasetExternalMediaWindowBatch.Part> readBatch(UserIdentity subject, String tenant,
            DatasetExternalMediaManifest.DeclaredMember declared, DatasetExternalMediaManifest.Member retained,
            Instant horizon, List<DatasetExternalMediaWindowBatch.Request> requests, Runnable requireCurrent,
            DatasetMediaRangeCache.Identity identity) {
        var groups = DatasetExternalMediaWindowBatch.forMember(requests, retained.offset(), retained.length());
        var parts = new HashMap<String, DatasetExternalMediaWindowBatch.Part>();
        for (var group : groups) {
            var joined = read(subject, tenant, declared, retained, horizon, group.window(), requireCurrent, identity);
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

    void requireCurrentStages(UserIdentity subject, String tenant,
            java.util.List<DatasetExternalMediaManifest.DeclaredMember> declarations) {
        declarations.forEach(member ->
                fileAccess.requireCurrentRetentionStage(subject, tenant, scope(member)));
    }

    private static FileSpaceAccessService.StageHeadScope scope(DatasetExternalMediaManifest.DeclaredMember member) {
        return new FileSpaceAccessService.StageHeadScope(member.stageId(), member.stageRevision(),
                member.profileName(), member.profileIncarnation().toString(), member.profileRevision());
    }

    DatasetExternalMediaManifest prove(UserIdentity subject, String tenant,
            DatasetExternalMediaManifest.Declaration declaration,
            String definitionSha256, Instant retainThrough, Runnable requireOwner) {
        var confirmed = new ArrayList<DatasetExternalMediaManifest.Member>();
        // A receipt is local to this authenticated publication and its one fixed horizon.
        var originals = new HashMap<DatasetExternalMediaManifest.ProofTarget, StageObjectRetention.Proof>();
        for (var member : declaration.members()) {
            requireOwner.run();
            var scope = scope(member);
            var target = member.proofTarget();
            var proof = originals.get(target);
            if (proof == null) {
                var challenge = new StageObjectRetention.Challenge(member.object(), member.objectSha256(),
                        retainThrough.toEpochMilli());
                var grant = fileAccess.stageRetentionProof(subject, tenant, scope, member.path(), challenge);
                proof = retain.apply(grant, challenge);
                originals.put(target, proof);
            }
            // Revalidate after provider I/O and before admitting every independently selected clip.
            fileAccess.requireCurrentRetentionStage(subject, tenant, scope);
            requireOwner.run();
            confirmed.add(member.prove(proof.challenge().revision(), proof.challenge().contentSha256(),
                    Instant.ofEpochMilli(proof.retainedUntilEpochMillis())));
        }
        return new DatasetExternalMediaManifest(definitionSha256, retainThrough, confirmed);
    }

    @FunctionalInterface
    private interface StageRetentionWindowReader {
        StageObjectRetention.JoinedWindow read(FileAccessGrant grant, StageObjectRetention.Challenge challenge,
                StageObjectRetention.Window window);
    }
}
