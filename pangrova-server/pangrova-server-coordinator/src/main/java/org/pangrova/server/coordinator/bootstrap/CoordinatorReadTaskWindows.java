package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.ReadTaskWindow;
import org.pangrova.metastore.client.TaskWindowRecovery;
import org.pangrova.protocol.meta.v1.TaskWindowMutationReceipt;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/** Binds a single ordinary output to its exact submitted attempt and the tracker's physical drain fact. */
final class CoordinatorReadTaskWindows {
    private static final Duration DRAIN_BUDGET = Duration.ofSeconds(5);
    private final Map<String, Pending> outstanding = new HashMap<>();
    private final TaskWindowObjects objects;
    private final Path admission;

    CoordinatorReadTaskWindows(TaskWindowObjects objects, Path admission, CoordinatorTaskTracker tasks) {
        this.objects = objects;
        this.admission = admission;
        tasks.addExecutionDrainListener(this::drain);
        tasks.addQueryRetirementListener(this::retire);
    }

    void issue(CoordinatorMetaRuntime runtime, TaskWindowRecovery windows, ReadTaskWindow.Source source,
            TaskAdmissionSealRequest seal,
            String tenant, Instant expiry, Instant deadline, MetaCallDeadline workflow) throws IOException {
        String execution = seal.getAttempt().getQueryOrJobId();
        var custody = TaskWindowCustody.begin(admission, seal.getAttempt().getExecutionOwner().getOwnerIncarnation(),
                execution);
        var roster = objects.put(custody, tenant, execution, TaskWindowObjects.Purpose.ROSTER, seal.toByteArray(),
                workflow, () -> runtime.requireConfirmedReady(workflow));
        var window = windows.readOutput(source, seal, roster.revision(), roster.sha256(), expiry);
        var pending = new Pending(runtime, windows, window, seal, tenant, custody);
        synchronized (outstanding) {
            if (outstanding.size() >= CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS
                    || outstanding.putIfAbsent(execution, pending) != null) {
                throw new IllegalStateException("Duplicate or excessive outstanding read window");
            }
        }
        pending.dispatch(deadline, workflow);
    }

    private void drain(TaskReport report) {
        Pending pending;
        synchronized (outstanding) {
            pending = outstanding.get(report.getAttempt().getQueryOrJobId());
        }
        if (pending == null) return;
        try {
            pending.drain(report);
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot retain exact task window completion", failure);
        }
    }

    private void retire(String execution) {
        synchronized (outstanding) {
            var pending = outstanding.get(execution);
            if (pending != null && pending.released) outstanding.remove(execution);
        }
    }

    private static ByteString operation() {
        return ByteString.copyFromUtf8(UUID.randomUUID().toString());
    }

    private final class Pending {
        private final CoordinatorMetaRuntime runtime;
        private final TaskWindowRecovery windows;
        private final ReadTaskWindow window;
        private final TaskAdmissionSealRequest seal;
        private final String tenant;
        private final TaskWindowCustody custody;
        private boolean dispatched;
        private TaskWindowMutationRequest terminal;
        private String terminalDigest;
        private org.pangrova.filesystem.api.object.ReservedObjectTransfer.Verified verifiedReport;
        private volatile boolean released;

        private Pending(CoordinatorMetaRuntime runtime, TaskWindowRecovery windows, ReadTaskWindow window,
                TaskAdmissionSealRequest seal, String tenant, TaskWindowCustody custody) {
            this.runtime = runtime;
            this.windows = windows;
            this.window = window;
            this.seal = seal;
            this.tenant = tenant;
            this.custody = custody;
        }

        synchronized void dispatch(Instant deadline, MetaCallDeadline workflow) throws IOException {
            submit(window.open(operation(), deadline), deadline, workflow);
            submit(window.reserve(operation(), deadline), deadline, workflow);
            submit(window.dispatch(operation(), deadline), deadline, workflow);
            dispatched = true;
        }

        private TaskWindowMutationReceipt submit(TaskWindowRecovery.Operation operation, Instant deadline,
                MetaCallDeadline workflow) throws IOException {
            var original = operation.original();
            custody.save(TaskWindowCustody.action(original), original.toByteArray());
            runtime.requireConfirmedReady(workflow);
            try {
                var result = operation.submit();
                if (!result.hasReceipt()) throw new IllegalStateException(
                        "Meta task window " + original.getActionCase() + " rejected: "
                                + result.getUnavailable().getReason());
                return result.getReceipt();
            } catch (StatusRuntimeException failure) {
                return switch (failure.getStatus().getCode()) {
                    case UNAVAILABLE, UNKNOWN, DEADLINE_EXCEEDED -> resolve(original, deadline, workflow);
                    default -> throw failure;
                };
            }
        }

        private TaskWindowMutationReceipt resolve(TaskWindowMutationRequest original, Instant deadline,
                MetaCallDeadline workflow) throws IOException {
            runtime.requireConfirmedReady(workflow);
            var status = windows.resolve(custody.original(original), deadline);
            if (!status.hasReceipt()) {
                throw new IllegalStateException("Unresolved task window " + original.getActionCase());
            }
            return status.getReceipt();
        }

        synchronized void drain(TaskReport report) throws IOException {
            if (!dispatched || !report.getAttempt().equals(seal.getAttempt())) {
                throw new IllegalStateException("Drain does not name the original dispatched read");
            }
            var bytes = report.toByteArray();
            String digest = Sha256Digests.sha256Hex(bytes);
            if (terminalDigest != null && !terminalDigest.equals(digest)) {
                throw new IllegalStateException("Conflicting task window drain");
            }
            if (released) return;
            var deadline = MetaCallDeadline.absoluteAfter(DRAIN_BUDGET);
            var workflow = MetaCallDeadline.start(deadline, DRAIN_BUDGET);
            runtime.requireConfirmedReady(workflow);
            TaskWindowMutationReceipt receipt;
            if (terminal != null) {
                receipt = resolve(terminal, deadline, workflow);
            } else {
                if (terminalDigest == null) {
                    window.validateTerminal(seal, report);
                    terminalDigest = digest;
                    verifiedReport = objects.put(custody, tenant, seal.getAttempt().getQueryOrJobId(),
                            TaskWindowObjects.Purpose.REPORT, bytes, workflow,
                            () -> runtime.requireConfirmedReady(workflow));
                }
                if (verifiedReport == null) {
                    throw new IllegalStateException("Unconfirmed window report cannot be submitted again");
                }
                var output = verifiedReport;
                var prepared = report.getState() == TaskState.TASK_STATE_FINISHED
                        ? window.complete(operation(), deadline, seal, report,
                                output.revision(), output.sha256())
                        : window.cancel(operation(), deadline, seal, report);
                terminal = prepared.original();
                receipt = submit(prepared, deadline, workflow);
            }
            if (!receipt.getReleased() || receipt.getCreditsUsed() != 0) {
                throw new IllegalStateException("Read window still retains a slot or credit");
            }
            released = true;
        }
    }
}
