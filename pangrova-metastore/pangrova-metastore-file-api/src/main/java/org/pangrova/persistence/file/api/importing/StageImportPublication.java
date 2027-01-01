package org.pangrova.persistence.file.api.importing;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.persistence.file.api.importing.StageImportStore.PendingMultipart;
import org.pangrova.persistence.file.api.importing.StageImportStore.SnapshotPublication;
import org.pangrova.persistence.file.api.importing.StageImportStore.StageWriteIntent;
import org.pangrova.persistence.file.api.importing.StageImportStore.State;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.List;
import java.util.UUID;

/** Publication facts shared by governed copies and independently qualified exact destinations. */
@Experimental
public interface StageImportPublication {
    State seal(StageImportManifest manifest, UserIdentity identity, ExecutionAnchor anchor);

    State read(UUID id, String manifestSha256, UserIdentity identity, ExecutionAnchor anchor);

    void openMultipart(StageImportAccess.Request request, ManagedBlobStorage.MultipartHandle handle,
            UserIdentity identity, ExecutionAnchor anchor);

    void resolveMultipart(StageImportAccess.Request request, ManagedBlobStorage.MultipartResolution resolution,
            UserIdentity identity, ExecutionAnchor anchor);

    List<PendingMultipart> pendingMultipart(UUID id, String manifestSha256,
            UserIdentity identity, ExecutionAnchor anchor);

    State bindWrite(UUID id, String manifestSha256, StageWriteIntent binding, UserIdentity identity,
            ExecutionAnchor anchor);

    State publish(UUID id, String manifestSha256, SnapshotPublication publication,
            UserIdentity identity, ExecutionAnchor anchor);

    State abort(UUID id, String manifestSha256, UserIdentity identity, ExecutionAnchor anchor);

    /** The exact channel cannot be selected by a governed-content ticket. */
    static StageImportStore exactOwner(StageImportPublication owner) {
        if (owner instanceof StageImportStore exact) return exact;
        throw new IllegalStateException("A private exact Stage owner is required");
    }
}
