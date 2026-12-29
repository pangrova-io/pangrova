package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.meta.v1.TaskWindowCancelAction;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowUnavailable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** One authorization-only probe. No SubmitTask sender or Worker task owner exists in this fixture. */
record LiveReadWindow(TaskWindowRecovery windows, ReadTaskWindow window, TaskWindowMutationRequest dispatch,
        LocalVersionedObjects storage, Instant deadline) {
    private static final String SCOPE = "0b".repeat(32);

    static LiveReadWindow open(Path directory, TaskWindowRecovery windows, LiveReadTask.Active current, Instant deadline)
            throws IOException {
        // The provider is test-local. Persist and verify the exact canonical seal before publication.
        var seal = current.seal();
        var storage = new LocalVersionedObjects(Files.createTempDirectory(directory, "private-task-window"));
        var ref = retain(storage, seal.getAttempt().getQueryOrJobId(), "roster", seal.toByteArray());
        var window = windows.readOutput(ReadTaskWindow.Source.TABLE_FREE, seal, ref.revision(), ref.contentSha256(),
                Instant.ofEpochMilli(seal.getDeadlineEpochMs()));
        var opened = window.open(operation(), deadline).submit();
        assertTrue(opened.getReceipt().hasOpened(), opened::toString);
        current.requireDenied();
        var reserved = window.reserve(operation(), deadline).submit();
        assertTrue(reserved.getReceipt().hasReserved(), reserved::toString);
        current.requireDenied();
        var workerId = current.lease().getFence().getIdentity().getWorkerId();
        var host = workerId + ".worker.example";
        for (var mismatch : new TaskWindowRecovery.Operation[] {
                window.dispatch(operation(), deadline, workerId, host, 8091),
                window.dispatch(operation(), deadline, workerId, "other.worker.example", 8090),
                window.dispatch(operation(), deadline, "other-worker", host, 8090)}) {
            assertEquals(TaskWindowUnavailable.Reason.PERMISSION_DENIED,
                    mismatch.submit().getUnavailable().getReason());
            assertTrue(windows.resolve(mismatch.original(), deadline).hasMissing());
            current.requireDenied();
        }
        var prepared = window.dispatch(operation(), deadline, workerId, host, 8090);
        var committed = prepared.submit();
        assertTrue(committed.getReceipt().hasDispatched(), committed::toString);
        assertEquals(committed.getReceipt(), windows.resolve(prepared.original(), deadline).getReceipt());
        return new LiveReadWindow(windows, window, prepared.original(), storage, deadline);
    }

    private static TransferObject retain(LocalVersionedObjects storage, String execution, String purpose,
            byte[] bytes) throws IOException {
        var digest = Sha256Digests.sha256Hex(bytes);
        var target = new TransferTarget(new ExactObjectRevision.Target(StorageType.S3, SCOPE,
                "private/source-frame/task-window/" + Sha256Digests.sha256Hex("tenant-a") + "/"
                        + Sha256Digests.sha256Hex(execution) + "/" + purpose + "/" + digest + ".pb", bytes.length), digest);
        var original = storage.putOriginal(target, bytes);
        storage.requireOriginal(target, original, bytes, 64 * 1024);
        return original;
    }

    void closeUnsent(LiveReadTask.Active current) throws IOException {
        var original = dispatch.getDispatch();
        var cancel = TaskWindowCancelAction.newBuilder().setOwnerFence(original.getOwnerFence())
                .setSlotIndex(0).setAttemptNumber(1).setAttemptId(original.getAttemptId())
                .setRequestChecksum(original.getRequestChecksum()).setProvenDrain(false).setCancelWindow(true);
        var draft = dispatch.toBuilder().clearIntentSha256().setOperationId(operation()).setCancel(cancel);
        var denied = windows.cancel(draft.build()).submit();
        assertEquals(TaskWindowUnavailable.Reason.DRAIN_UNPROVEN, denied.getUnavailable().getReason());
        // The probe retains only the seal. No physical request is ever submitted. This receipt is for
        // the local no-owner case and cannot establish drain of a remotely submitted Native task.
        var exit = CanonicalTaskAdmissionSeals.closedWithoutOwner(current.seal());
        var receipt = retain(storage, current.seal().getAttempt().getQueryOrJobId(), "no-owner", exit.toByteArray());
        var release = window.cancel(operation(), deadline, current.seal(), exit);
        assertEquals(ByteString.copyFrom(HexFormat.of().parseHex(receipt.contentSha256())),
                release.original().getCancel().getDrainProofSha256());
        var result = release.submit();
        assertTrue(result.getReceipt().hasCancelled(), result::toString);
        assertTrue(result.getReceipt().getReleased());
        assertEquals(0, result.getReceipt().getCreditsUsed());
        storage.requireObjectCount(2);
    }

    private static ByteString operation() {
        return ByteString.copyFromUtf8(UUID.randomUUID().toString());
    }
}
