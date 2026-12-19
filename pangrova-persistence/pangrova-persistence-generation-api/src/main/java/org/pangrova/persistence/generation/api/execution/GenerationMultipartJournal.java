package org.pangrova.persistence.generation.api.execution;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.execution.GenerationMultipart.Draft;
import org.pangrova.generation.api.execution.GenerationMultipart.State;
import org.pangrova.generation.api.execution.GenerationMultipart.Part;
import org.pangrova.generation.api.execution.GenerationMultipart.Completion;
import org.pangrova.generation.api.execution.GenerationMultipart.Verification;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** Original durable multipart metadata for one existing generation attempt. */
@Internal
public interface GenerationMultipartJournal {
    default State reserve(GenerationLease lease, Draft draft, Instant now) {
        return reserve(lease, draft, Optional.empty(), now);
    }

    /** The Native caller's prepared target must match the original allocation before insertion. */
    State reserve(GenerationLease lease, Draft draft, Optional<String> preparedTarget, Instant now);

    State load(GenerationLease lease, int ordinal, Instant now);

    State beginInitiation(GenerationLease lease, int ordinal, Instant now);

    State recordUpload(GenerationLease lease, int ordinal, String originalUploadId, Instant now);

    State beginPart(GenerationLease lease, int ordinal, int part, Instant now);

    State recordPart(GenerationLease lease, int ordinal, String uploadId, Part original, Instant now);

    List<Part> partsAfter(GenerationLease lease, int ordinal, int afterPart, Instant now);

    State beginCompletion(GenerationLease lease, int ordinal, Instant now);

    State recordCompletion(GenerationLease lease, int ordinal, String uploadId, Completion original, Instant now);

    State recordVerified(GenerationLease lease, int ordinal, Verification original, Instant now);

    State beginAbort(GenerationLease lease, int ordinal, Instant now);

    State recordAbort(GenerationLease lease, int ordinal, String uploadId, Instant now);

}
