package org.pangrova.generation.api.execution;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.execution.GenerationMultipart.Completion;
import org.pangrova.generation.api.execution.GenerationMultipart.Draft;
import org.pangrova.generation.api.execution.GenerationMultipart.MeasuredReadback;
import org.pangrova.generation.api.execution.GenerationMultipart.Part;
import org.pangrova.generation.api.execution.GenerationMultipart.State;

import java.util.List;

/**
 * Closed, typed requests against the original task-local multipart owner.
 * The request contains only operation values, never a lease or a provider
 * client. Each operation uses the existing domain reply and validation.
 */
@Internal
public sealed interface GenerationMultipartRequest<R> {
    /** Delegates only to the caller's existing task-local control. */
    R dispatch(GenerationMultipartControl owner);

    record Reserve(Draft draft, String preparedTarget) implements GenerationMultipartRequest<State> {
        @Override public State dispatch(GenerationMultipartControl owner) {
            return owner.reserve(draft, preparedTarget);
        }
    }

    record Load(int ordinal) implements GenerationMultipartRequest<State> {
        @Override public State dispatch(GenerationMultipartControl owner) {
            return owner.load(ordinal);
        }
    }

    record BeginInitiation(int ordinal) implements GenerationMultipartRequest<State> {
        @Override public State dispatch(GenerationMultipartControl owner) {
            return owner.beginInitiation(ordinal);
        }
    }

    record RecordUpload(int ordinal, String uploadId) implements GenerationMultipartRequest<State> {
        @Override public State dispatch(GenerationMultipartControl owner) {
            return owner.recordUpload(ordinal, uploadId);
        }
    }

    record BeginPart(int ordinal, int partNumber) implements GenerationMultipartRequest<State> {
        @Override public State dispatch(GenerationMultipartControl owner) {
            return owner.beginPart(ordinal, partNumber);
        }
    }

    record RecordPart(int ordinal, String uploadId, Part part) implements GenerationMultipartRequest<State> {
        @Override public State dispatch(GenerationMultipartControl owner) {
            return owner.recordPart(ordinal, uploadId, part);
        }
    }

    record PartsAfter(int ordinal, int afterPart) implements GenerationMultipartRequest<List<Part>> {
        @Override public List<Part> dispatch(GenerationMultipartControl owner) {
            return owner.partsAfter(ordinal, afterPart);
        }
    }

    record BeginCompletion(int ordinal) implements GenerationMultipartRequest<State> {
        @Override public State dispatch(GenerationMultipartControl owner) {
            return owner.beginCompletion(ordinal);
        }
    }

    record RecordCompletion(int ordinal, String uploadId, Completion completion)
            implements GenerationMultipartRequest<State> {
        @Override public State dispatch(GenerationMultipartControl owner) {
            return owner.recordCompletion(ordinal, uploadId, completion);
        }
    }

    record RecordVerified(int ordinal, MeasuredReadback observed) implements GenerationMultipartRequest<State> {
        @Override public State dispatch(GenerationMultipartControl owner) {
            return owner.recordVerified(ordinal, observed);
        }
    }

    record BeginAbort(int ordinal) implements GenerationMultipartRequest<State> {
        @Override public State dispatch(GenerationMultipartControl owner) {
            return owner.beginAbort(ordinal);
        }
    }

    record RecordAbort(int ordinal, String uploadId) implements GenerationMultipartRequest<State> {
        @Override public State dispatch(GenerationMultipartControl owner) {
            return owner.recordAbort(ordinal, uploadId);
        }
    }
}
