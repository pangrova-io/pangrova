package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.api.access.StageObjectRetention;
import org.pangrova.file.worker.WorkerFileClient;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Objects;

/** Verifies every external member through the original Stage authorization and Worker I/O owner. */
public final class DatasetExternalMediaProofs {
    private final FileSpaceAccessService fileAccess;
    private final WorkerFileClient workers;

    public DatasetExternalMediaProofs(FileSpaceAccessService fileAccess, WorkerFileClient workers) {
        this.fileAccess = Objects.requireNonNull(fileAccess);
        this.workers = Objects.requireNonNull(workers);
    }

    DatasetExternalMediaManifest prove(UserIdentity subject, String tenant,
            DatasetExternalMediaManifest.Declaration declaration,
            String definitionSha256, Instant retainThrough, Runnable requireOwner) {
        var confirmed = new ArrayList<DatasetExternalMediaManifest.Member>();
        for (var member : declaration.members()) {
            requireOwner.run();
            var scope = new FileSpaceAccessService.StageHeadScope(member.stageId(), member.stageRevision(),
                    member.profileName(), member.profileIncarnation().toString(), member.profileRevision());
            var challenge = new StageObjectRetention.Challenge(member.object(), member.objectSha256(),
                    retainThrough.toEpochMilli());
            var grant = fileAccess.stageRetentionProof(subject, tenant, scope, member.path(), challenge);
            var proof = workers.requireRetention(grant, challenge);
            requireOwner.run();
            confirmed.add(member.prove(proof.challenge().revision(), proof.challenge().contentSha256(),
                    Instant.ofEpochMilli(proof.retainedUntilEpochMillis())));
        }
        return new DatasetExternalMediaManifest(definitionSha256, retainThrough, confirmed);
    }
}
