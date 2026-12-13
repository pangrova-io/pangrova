package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.UUID;

/** Bounded planner locator; never a Worker grant, retained receipt or authorization material. */
@Internal
public record LanceRecordedPlanningCommand(int version, UUID run, String originalScopeSha256) {
    public static final String PATH = "/v1/task/maintenance/lance-recorded-planning";
    public static final int MAX_BYTES = 4096;
    private static final int VERSION = 1;

    public LanceRecordedPlanningCommand {
        if (version != VERSION) throw new IllegalArgumentException("Unsupported Lance recorded planning command");
        Objects.requireNonNull(run);
        Sha256Digests.requireSha256(originalScopeSha256, "original Lance planning scope");
    }

    /** Generates only the locator of already authorized original planning. */
    public static LanceRecordedPlanningCommand from(CompactionPlanningRequest request,
            LanceCompactionAuthority.StageSource original, LanceOrdinaryRewriteGroup.Profile profile) {
        return new LanceRecordedPlanningCommand(VERSION, request.run().runId(),
                LanceRecordedPlanObservation.scopeDigest(request, original, profile));
    }

    /** Checks the selected original resolved authority before starting any Native read. */
    public void requireOriginal(CompactionPlanningRequest request, LanceCompactionAuthority.StageSource original,
            LanceOrdinaryRewriteGroup.Profile profile) {
        if (!run.equals(request.run().runId()) || !Sha256Digests.equalSha256(originalScopeSha256,
                LanceRecordedPlanObservation.scopeDigest(request, original, profile))) {
            throw new IllegalArgumentException("Lance planner command differs from its original authorized run");
        }
    }

    /** Sends no credential or provider descriptor in the selector. */
    public CompactionStageFrames.Frame encode() throws IOException {
        return CompactionStageFrames.encode(this, MAX_BYTES);
    }

    /** Checks the exact existing bound before command resolution. */
    public static LanceRecordedPlanningCommand decode(InputStream input) throws IOException {
        var command = CompactionStageFrames.read(input, MAX_BYTES, LanceRecordedPlanningCommand.class);
        if (command == null) throw new IOException("Missing original Lance planning command");
        return command;
    }
}
