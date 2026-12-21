package org.pangrova.protocol.catalog;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;

/** Bounded role-specific wire reply; decoding grants neither Worker nor publication authority. */
@Internal
public record LanceCompactionFinalReply(int version, String invocationId, String requestSha256,
        LanceCompactionFinalWorkerLease.Target worker, LanceCompactionFinalJoin.PhysicalReads reads,
        LanceCompactionFinalJoin.Frozen frozen, LanceCompactionVerifiedClosure.Observed observed,
        @JsonInclude(JsonInclude.Include.NON_NULL) LanceCompactionFinalJoin.ObservedIndex index) {
    private static final int VERSION = 1;

    public LanceCompactionFinalReply(int version, String invocationId, String requestSha256,
            LanceCompactionFinalWorkerLease.Target worker, LanceCompactionFinalJoin.PhysicalReads reads,
            LanceCompactionFinalJoin.Frozen frozen, LanceCompactionVerifiedClosure.Observed observed) {
        this(version, invocationId, requestSha256, worker, reads, frozen, observed, null);
    }

    public LanceCompactionFinalReply {
        if (version != VERSION || (frozen == null) == (observed == null) || (index != null && observed == null)) {
            throw new IllegalArgumentException("Expected one outcome in a supported Lance finalization reply");
        }
    }

    /** Encodes one role-specific outcome without serializing class names. */
    public static CompactionStageFrames.Frame encode(LanceCompactionFinalJoin join) throws IOException {
        var frozen = join.outcome() instanceof LanceCompactionFinalJoin.Frozen value ? value : null;
        var observer = join.outcome() instanceof LanceCompactionFinalJoin.Observation value ? value : null;
        return CompactionStageFrames.encode(new LanceCompactionFinalReply(VERSION, join.invocationId(),
                join.requestSha256(), join.worker(), join.reads(), frozen,
                observer == null ? null : observer.observed(), observer == null ? null : observer.index()),
                CompactionStageFrames.MAX_REPLY_BYTES);
    }

    /** Reads a bounded reply for the role already assigned by the caller. */
    public static LanceCompactionFinalJoin decode(InputStream input, LanceFinalizationRole expected)
            throws IOException {
        return decode(CompactionStageFrames.read(input, CompactionStageFrames.MAX_REPLY_BYTES,
                LanceCompactionFinalReply.class), expected);
    }

    /** Decode an already bounded response without copying the received bytes. */
    public static LanceCompactionFinalJoin decode(
            CompactionStageFrames.Frame frame, LanceFinalizationRole expected) throws IOException {
        if (frame.size() > CompactionStageFrames.MAX_REPLY_BYTES) throw new IOException("Lance final reply too large");
        return decode(frame.read(LanceCompactionFinalReply.class), expected);
    }

    private static LanceCompactionFinalJoin decode(
            LanceCompactionFinalReply reply, LanceFinalizationRole expected) throws IOException {
        Objects.requireNonNull(expected);
        if (reply == null || (reply.frozen() != null) != (expected == LanceFinalizationRole.PRODUCER)) {
            throw new IOException("Unexpected role in Lance finalization reply");
        }
        if (reply.invocationId() == null || reply.requestSha256() == null || reply.worker() == null
                || reply.reads() == null) {
            throw new IOException("Incomplete original Lance finalization reply");
        }
        try {
            return new LanceCompactionFinalJoin(reply.invocationId(), reply.requestSha256(), reply.worker(),
                    reply.reads(), reply.frozen() != null ? reply.frozen()
                            : new LanceCompactionFinalJoin.Observation(reply.observed(), reply.index()));
        } catch (IllegalArgumentException failure) {
            throw new IOException("Invalid original Lance finalization reply", failure);
        }
    }
}
