package org.pangrova.persistence.workflow.api.file;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.table.api.ownership.TableControlRecord;

import java.util.Objects;

/** Application-owned current subject and target resolution, independent of durable transaction evidence. */
@Internal
public interface StageImportCurrentSelection {
    record CurrentTarget(UserIdentity identity, TableControlRecord table) {
        public CurrentTarget {
            Objects.requireNonNull(identity);
            Objects.requireNonNull(table);
        }
    }

    StagePublicationMode publicationMode();

    CurrentTarget resolveCurrent(StageImportManifest manifest, UserIdentity identity);

    /** Describes the current managed column for an already selected target without recapturing its base. */
    StageImportJobStore.Destination describe(CurrentTarget current, long baseVersion);
}
