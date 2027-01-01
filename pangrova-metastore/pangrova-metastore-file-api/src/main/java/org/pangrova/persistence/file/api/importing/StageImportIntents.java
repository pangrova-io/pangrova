package org.pangrova.persistence.file.api.importing;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Job;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Submission;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.Optional;
import java.util.UUID;

/** Original requests shared by public admission and the owner of discovery checkpoints. */
@Experimental
public interface StageImportIntents {
    /** Submit once, or return only an identical previously accepted intent. */
    Job submit(Submission submission, UserIdentity identity);

    /** Resolve only the submitting tenant and principal with current access. */
    Optional<Job> find(UUID importId, String tenantId, String principal);

    /** A durable cancellation request does not prove physical drain. */
    Job cancel(UUID importId, String tenantId, UserIdentity identity);
}
