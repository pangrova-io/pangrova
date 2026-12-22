package org.pangrova.generation.api.execution;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.execution.GenerationMultipart.Completion;
import org.pangrova.generation.api.execution.GenerationMultipart.Draft;
import org.pangrova.generation.api.execution.GenerationMultipart.MeasuredReadback;
import org.pangrova.generation.api.execution.GenerationMultipart.Part;
import org.pangrova.generation.api.execution.GenerationMultipart.State;

import java.util.List;
import java.util.Objects;

/**
 * Synchronous control port bound by the caller to one already issued task.
 * The control owner commits each start/ack before returning; the Worker never
 * receives a database lease or a replacement provider authority.
 */
@Internal
public interface GenerationMultipartControl extends GenerationMultipartExchange {
    /** The local exchange joins exactly the existing owner operation before returning. */
    @Override
    default <R> R exchange(GenerationMultipartRequest<R> request) {
        return Objects.requireNonNull(request).dispatch(this);
    }

    State reserve(Draft draft, String preparedTarget);

    State load(int ordinal);

    State beginInitiation(int ordinal);

    State recordUpload(int ordinal, String originalUploadId);

    State beginPart(int ordinal, int part);

    State recordPart(int ordinal, String uploadId, Part original);

    List<Part> partsAfter(int ordinal, int afterPart);

    State beginCompletion(int ordinal);

    State recordCompletion(int ordinal, String uploadId, Completion original);

    State recordVerified(int ordinal, MeasuredReadback observed);

    State beginAbort(int ordinal);

    State recordAbort(int ordinal, String uploadId);
}
