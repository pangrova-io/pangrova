package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Role;

import java.io.IOException;
import java.io.InputStream;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

/** An original issuance locator for an authenticated Worker call, not an execution or publication grant. */
@Internal
public record LanceCompactionFinalCommand(int version, Role role, UUID run, String intentSha256,
        String invocationId, String requestSha256) {
    public static final String PATH = "/v1/task/maintenance/lance-finalization";
    public static final int MAX_BYTES = 4096;
    private static final int VERSION = 1;

    public LanceCompactionFinalCommand {
        if (version != VERSION || invocationId == null || !invocationId.matches("[a-f0-9]{32}")) {
            throw new IllegalArgumentException("Invalid Lance maintenance invocation frame");
        }
        Objects.requireNonNull(role);
        Objects.requireNonNull(run);
        Sha256Digests.requireSha256(intentSha256, "original Lance publication intent");
        Sha256Digests.requireSha256(requestSha256, "original Lance invocation request");
    }

    /** Builds a locator for the exact durable issuance, without transferring its catalog or credentials. */
    public static LanceCompactionFinalCommand from(Role role, SourcePrepareInvocation issued) {
        var locator = new LanceCompactionFinalCommand(VERSION, role, UUID.fromString(issued.executionId()),
                issued.fingerprint(), issued.invocationId(), HexFormat.of().formatHex(issued.requestSha256()));
        locator.requireOriginal(role, issued);
        return locator;
    }

    /** Bounded transport payload; the receiver must still fetch its original role from the current authority. */
    public CompactionStageFrames.Frame encode() throws IOException {
        return CompactionStageFrames.encode(this, MAX_BYTES);
    }

    /** Parse only the locator, before resolving any original execution scope or touching the filesystem. */
    public static LanceCompactionFinalCommand decode(InputStream input) throws IOException {
        var result = CompactionStageFrames.read(input, MAX_BYTES, LanceCompactionFinalCommand.class);
        if (result == null) throw new IOException("Missing Lance maintenance invocation frame");
        return result;
    }

    /** Does not authenticate the caller; checks correspondence with an already resolved durable invocation. */
    public void requireOriginal(Role expected, SourcePrepareInvocation issued) {
        if (role != expected || !run.toString().equals(issued.executionId())
                || !intentSha256.equals(issued.fingerprint()) || !invocationId.equals(issued.invocationId())
                || !Sha256Digests.equalSha256(requestSha256, HexFormat.of().formatHex(issued.requestSha256()))
                || pageIndex(role) != issued.pageIndex() || !afterPath(role).equals(issued.afterPath())) {
            throw new IllegalArgumentException("Lance maintenance command differs from its original issuance");
        }
    }

    /** The existing durable page discriminator for this role. */
    public static int pageIndex(Role role) {
        return switch (role) {
            case PRODUCER -> 1;
            case OBSERVER -> 2;
        };
    }

    /** The existing durable path discriminator for this role. */
    public static String afterPath(Role role) {
        return switch (role) {
            case PRODUCER -> "_pangrova/maintenance/finalization/producer";
            case OBSERVER -> "_pangrova/maintenance/finalization/observer";
        };
    }
}
