package org.pangrova.worker.jni;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.rest.task.TaskFileCustodyWire;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.task.ValidatedTaskSubmission;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.write.LanceOrdinaryFilePlan;
import org.pangrova.worker.jni.enums.OrdinaryFileReceiptPhase;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;

import java.net.URI;
import java.util.HexFormat;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * One Native original Task admission's metadata-only callback owner. It holds
 * no storage credentials, new identity, provider client or publication rights.
 * The caller supplies the already qualified local route from the original
 * catalog lease; the remote receiver still verifies the authenticated Worker.
 */
@Internal
public final class NativeOrdinaryFileCallbacks {
    private static final int SHA256_BYTES = 32;
    private final TaskRequest original;
    private final java.util.List<String> dataKeys;
    private final String transactionPrefix;
    private final String scope;
    private final StorageType provider;
    private final RemoteTaskStatusReporter.OrdinaryFileTransport reporter;

    /** Retain only the supplied original task, qualified scope and existing reporter. */
    public NativeOrdinaryFileCallbacks(ValidatedTaskSubmission admission, ByteString localScope,
            RemoteTaskStatusReporter reporter) {
        this(admission, localScope, () -> Objects.requireNonNull(reporter).ordinaryFileTransport());
    }

    /** Constructs a Native callback using just the original custody transport. */
    public static NativeOrdinaryFileCallbacks forTransport(ValidatedTaskSubmission admission, ByteString localScope,
            RemoteTaskStatusReporter.OrdinaryFileTransport reporter) {
        return new NativeOrdinaryFileCallbacks(admission, localScope, () -> reporter);
    }

    private NativeOrdinaryFileCallbacks(ValidatedTaskSubmission admission, ByteString localScope,
            Supplier<RemoteTaskStatusReporter.OrdinaryFileTransport> reporter) {
        original = Objects.requireNonNull(admission).submission().taskRequest();
        var bound = LanceOrdinaryFilePlan.require(original);
        if (localScope.size() != SHA256_BYTES || (bound.hasBaseManifest()
                && !localScope.equals(bound.getBaseManifest().getRevision().getScopeSha256()))) {
            throw new IllegalArgumentException("Expected the original ordinary file and qualified exact route");
        }
        provider = StorageObjectScope.requireRemoteProvider(
                original.getExecutionOptions().getWrite().getOutputBinding().getLance().getDatasetUri());
        for (String location : LanceOrdinaryFilePlan.locations(bound)) {
            if (StorageObjectScope.requireRemoteProvider(location) != provider) {
                throw new IllegalArgumentException("Original data roster differs from its installed provider");
            }
        }
        dataKeys = LanceOrdinaryFilePlan.locations(bound).stream()
                .map(uri -> URI.create(uri).getRawPath().substring(1)).toList();
        transactionPrefix = URI.create(LanceOrdinaryFilePlan.inventory(original).ordinaryTransaction().prefix())
                .getRawPath().substring(1);
        scope = digest(localScope.toByteArray());
        this.reporter = Objects.requireNonNull(reporter.get());
    }

    /** No retained task identifier, object key or security context is accepted from the Native callback. */
    public StartReceipt start(long size, byte[] sha256) {
        return start(TaskFileCustodyRequest.Role.DATA, 0, size, sha256);
    }

    /** Same original task, separately retained official transaction metadata. */
    public StartReceipt startTransaction(long size, byte[] sha256) {
        return start(TaskFileCustodyRequest.Role.TRANSACTION, 0, size, sha256);
    }

    /** Actual closed official empty transaction; never a DATA allocation. */
    public StartReceipt startEmptyTransaction(long size, byte[] sha256) {
        return start(TaskFileCustodyRequest.Role.EMPTY_TRANSACTION, 0, size, sha256);
    }

    /** One actual closed DATA file from the original pre-issued ordinal. */
    public StartReceipt startData(int ordinal, long size, byte[] sha256) {
        return start(TaskFileCustodyRequest.Role.DATA, ordinal, size, sha256);
    }

    public void acknowledgeData(int ordinal, long size, byte[] sha256, byte[] revision) {
        acknowledge(TaskFileCustodyRequest.Role.DATA, ordinal, size, sha256, revision);
    }

    public void confirmData(int ordinal, long size, byte[] sha256, byte[] revision, byte[] observedSha256) {
        confirm(TaskFileCustodyRequest.Role.DATA, ordinal, size, sha256, revision, observedSha256);
    }

    private StartReceipt start(TaskFileCustodyRequest.Role role, int ordinal, long size, byte[] sha256) {
        var file = file(role, ordinal, size, sha256);
        var result = reporter.exchangeFile(file, file.start(), original.getDeadlineEpochMs());
        return switch (result.getOutcomeCase()) {
            case PUT_ONCE -> new StartReceipt(OrdinaryFileReceiptPhase.PUT_ONCE, ByteString.EMPTY);
            case UNCERTAIN -> new StartReceipt(OrdinaryFileReceiptPhase.UNCERTAIN, ByteString.EMPTY);
            case ACKNOWLEDGED -> new StartReceipt(OrdinaryFileReceiptPhase.ACKNOWLEDGED,
                    result.getAcknowledged().toByteString());
            case VERIFIED -> new StartReceipt(OrdinaryFileReceiptPhase.VERIFIED, result.getVerified().toByteString());
            default -> throw new IllegalStateException("Unknown original file start outcome");
        };
    }

    /** Receives only the genuine exact original provider version and closed-file facts. */
    public void acknowledge(long size, byte[] sha256, byte[] revision) {
        acknowledge(TaskFileCustodyRequest.Role.DATA, 0, size, sha256, revision);
    }

    /** Preserve the original immutable sidecar acknowledgement, never the current version. */
    public void acknowledgeTransaction(long size, byte[] sha256, byte[] revision) {
        acknowledge(TaskFileCustodyRequest.Role.TRANSACTION, 0, size, sha256, revision);
    }

    public void acknowledgeEmptyTransaction(long size, byte[] sha256, byte[] revision) {
        acknowledge(TaskFileCustodyRequest.Role.EMPTY_TRANSACTION, 0, size, sha256, revision);
    }

    private void acknowledge(TaskFileCustodyRequest.Role role, int ordinal, long size, byte[] sha256, byte[] revision) {
        var file = file(role, ordinal, size, sha256);
        var request = file.acknowledge(decode(revision));
        requireOutcome(reporter.retainFileAcknowledgement(file, request),
                TaskFileCustodyReply.OutcomeCase.ACKNOWLEDGED);
    }

    /** Independent Native readback of this exact acknowledged revision. */
    public void confirm(long size, byte[] sha256, byte[] revision, byte[] observedSha256) {
        confirm(TaskFileCustodyRequest.Role.DATA, 0, size, sha256, revision, observedSha256);
    }

    /** Independent version-pinned official transaction readback. */
    public void confirmTransaction(long size, byte[] sha256, byte[] revision, byte[] observedSha256) {
        confirm(TaskFileCustodyRequest.Role.TRANSACTION, 0, size, sha256, revision, observedSha256);
    }

    public void confirmEmptyTransaction(long size, byte[] sha256, byte[] revision, byte[] observedSha256) {
        confirm(TaskFileCustodyRequest.Role.EMPTY_TRANSACTION, 0, size, sha256, revision, observedSha256);
    }

    private void confirm(TaskFileCustodyRequest.Role role, int ordinal, long size, byte[] sha256, byte[] revision,
            byte[] observedSha256) {
        var file = file(role, ordinal, size, sha256);
        var request = file.confirm(decode(revision), digest(observedSha256));
        requireOutcome(reporter.exchangeFile(file, request, original.getDeadlineEpochMs()),
                TaskFileCustodyReply.OutcomeCase.VERIFIED);
    }

    private TaskFileCustodyWire file(TaskFileCustodyRequest.Role role, int ordinal, long size, byte[] sha256) {
        String closed = digest(sha256);
        String key = switch (role) {
            case DATA -> dataKeys.get(ordinal);
            case TRANSACTION, EMPTY_TRANSACTION -> transactionPrefix + "/transaction-" + closed + ".pb";
            default -> throw new IllegalArgumentException("Missing ordinary file role");
        };
        return new TaskFileCustodyWire(original, role, ordinal,
                new ExactObjectRevision.Target(provider, scope, key, size), closed);
    }

    private static ExactObjectRevision decode(byte[] encoded) {
        if (encoded.length == 0 || encoded.length > TaskFileCustodyWire.MAX_BODY_BYTES) {
            throw new IllegalArgumentException("Expected a bounded retained version");
        }
        try {
            return ObjectRevisionCodec.decode(ExactObjectRevisionRef.parseFrom(encoded));
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Invalid retained exact version", malformed);
        }
    }

    private static void requireOutcome(TaskFileCustodyReply result, TaskFileCustodyReply.OutcomeCase expected) {
        if (result.getOutcomeCase() != expected) {
            throw new IllegalStateException("Original durable file receipt not confirmed");
        }
    }

    private static String digest(byte[] value) {
        if (value.length != SHA256_BYTES) throw new IllegalArgumentException("Expected SHA-256");
        return HexFormat.of().formatHex(value);
    }

    /** Process-local typed projection of the durable, correlated HTTP reply. */
    @Internal
    public record StartReceipt(OrdinaryFileReceiptPhase phase, ByteString exactRevision) {
        public StartReceipt {
            exactRevision = ByteString.copyFrom(exactRevision.asReadOnlyByteBuffer());
        }

        /** Returns a detached view of the same original retained revision. */
        @Override public ByteString exactRevision() {
            return ByteString.copyFrom(exactRevision.asReadOnlyByteBuffer());
        }

        public String phaseName() { return phase.name(); }
        public byte[] revisionBytes() { return exactRevision.toByteArray(); }
    }
}
