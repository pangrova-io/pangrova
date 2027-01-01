package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.query.api.journal.TaskStateEvent;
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

/** Ordinary outputs remain exclusive. Exchange partitions carry independent dispatch and drain facts. */
final class CoordinatorReadTaskWindows {
    private static final Duration DRAIN_BUDGET = Duration.ofSeconds(5);
    private record Key(String execution, String task) { }

    /** A common durable opening. This local barrier cannot itself authorize any Worker or a retry. */
    static final class PaimonGroup {
        final org.pangrova.protocol.catalog.PaimonInsertRoster roster;
        private org.pangrova.filesystem.api.object.ReservedObjectTransfer.Verified object;
        private TaskWindowRecovery authority;
        private Instant expiry;
        private int confirmed;
        private volatile boolean ready;
        PaimonGroup(org.pangrova.protocol.catalog.PaimonInsertRoster roster) { this.roster = roster; }
        void verify() {
            if (confirmed != roster.count() || object == null || authority == null) throw new IllegalStateException("Incomplete Paimon writer cohort");
            authority.requirePaimonReserved(roster, MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5)));
            ready = true;
        }
    }
    private final Map<String,PaimonGroup> paimon = new HashMap<>();
    private final Map<Key, Pending> outstanding = new HashMap<>();
    // Local exclusion only; the durable original custody and Meta receipt still own every transition.
    // Retain an uncertain preparation until the original execution retires, never start another PUT.
    private final Map<Key, Boolean> preparing = new HashMap<>();
    private final TaskWindowObjects objects;
    private final Path admission;

    CoordinatorReadTaskWindows(TaskWindowObjects objects, Path admission, CoordinatorTaskTracker tasks) {
        tasks.bindOriginalPaimonDeleteWinner((request,report)->originalPaimonDelete(tasks,request,report));
        this.objects = objects;
        this.admission = admission;
        tasks.addExecutionDrainListener(this::drain);
        tasks.addQueryRetirementListener(this::retire);
    }

    record Permit(ByteString approval, TaskStateEvent event, MetaCallDeadline workflow, Instant deadline,
            Runnable requireCurrent) { }

    void reserve(CoordinatorMetaRuntime runtime, TaskWindowRecovery windows, ReadTaskWindow.Source source,
            TaskAdmissionSealRequest seal,
            String tenant, Instant expiry, Permit permit) throws IOException {
        reserve(runtime, windows, source, seal, tenant, expiry, permit, null, 0);
    }

    void reserve(CoordinatorMetaRuntime runtime, TaskWindowRecovery windows, ReadTaskWindow.Source source,
            TaskAdmissionSealRequest seal, String tenant, Instant expiry, Permit permit, PaimonGroup group, int ordinal) throws IOException {
        var workflow = permit.workflow();
        String execution = seal.getAttempt().getQueryOrJobId();
        var key = new Key(execution, seal.getAttempt().getTaskId());
        boolean remote = permit.event().issuance().drainIdentity().remoteShuffle();
        permit.requireCurrent().run();
        // Check exclusivity and bounded capacity before entering provider I/O.
        synchronized (outstanding) {
            var prior = paimon.get(execution);
            if (prior != null && prior != group || group != null && (remote || source != ReadTaskWindow.Source.paimonInsert()
                    || ordinal != group.confirmed || !group.roster.member(ordinal).seal().equals(seal)
                    || (ordinal == 0 ? prior != null || outstanding.keySet().stream().anyMatch(k -> k.execution().equals(execution))
                        || preparing.keySet().stream().anyMatch(k -> k.execution().equals(execution)) : prior != group))) {
                throw new IllegalStateException("Conflicting original Paimon window");
            }
            if (group != null && ordinal == 0) paimon.put(execution,group);
            if (outstanding.size() + preparing.size() >= CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS
                    || outstanding.containsKey(key) || preparing.containsKey(key)
                    || outstanding.entrySet().stream().anyMatch(entry -> entry.getKey().execution().equals(execution)
                            && group == null && (!remote || !entry.getValue().remote))
                    || preparing.entrySet().stream().anyMatch(entry -> entry.getKey().execution().equals(execution)
                            && group == null && (!remote || !entry.getValue()))) {
                throw new IllegalStateException("Duplicate or excessive outstanding read window");
            }
            preparing.put(key, remote);
        }
        var custody = TaskWindowCustody.begin(admission, seal.getAttempt().getExecutionOwner().getOwnerIncarnation(),
                execution, group != null ? group.roster.member(ordinal).commitment(ordinal) : remote || source.originalMaterializationWriter() ? source.id() : ByteString.EMPTY);
        org.pangrova.filesystem.api.object.ReservedObjectTransfer.Verified roster;
        if (group == null || ordinal == 0) {
            roster = objects.put(custody, tenant, execution, TaskWindowObjects.Purpose.ROSTER,
                    group == null ? source.rosterBody(seal).toByteArray() : group.roster.manifest().toByteArray(), workflow, () -> {
                        runtime.requireConfirmedReady(workflow);
                        permit.requireCurrent().run();
                    });
            if (group != null) {
                group.object = roster; group.authority = windows;
                var upper = Instant.ofEpochMilli(group.roster.deadlineEpochMillis());
                group.expiry = expiry.isBefore(upper) ? expiry : upper;
            }
        } else {
            roster = java.util.Objects.requireNonNull(group.object);
        }
        var window = group == null ? windows.readOutput(source, seal, roster.revision(), roster.sha256(), expiry)
                : windows.paimonMember(group.roster, ordinal, roster.revision(), roster.sha256(), group.expiry);
        var pending = new Pending(runtime, windows, window, seal, tenant, custody, permit, group);
        if (group != null && ordinal != 0) pending.opened = true; // The exact first member's Open was confirmed.
        synchronized (outstanding) {
            if (!Boolean.valueOf(remote).equals(preparing.get(key))
                    || outstanding.putIfAbsent(key, pending) != null) {
                throw new IllegalStateException("Original read window preparation was retired");
            }
            preparing.remove(key);
        }
        pending.reserve();
        if (group != null) group.confirmed++;
    }

    private Pending required(String execution, String task) {
        synchronized (outstanding) {
            var pending = outstanding.get(new Key(execution, task));
            if (pending == null) throw new IllegalStateException("Missing reserved SQL task window");
            return pending;
        }
    }

    ByteString dispatch(CoordinatorMetaRuntime runtime, TaskAdmissionSealRequest seal, WorkerInfo worker) {
        try {
            return required(seal.getAttempt().getQueryOrJobId(), seal.getAttempt().getTaskId())
                    .dispatch(runtime, seal, worker);
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot establish original SQL task dispatch", failure);
        }
    }

    void requireDispatched(TaskStateEvent event) {
        required(event.queryId(), event.taskId()).requireDispatched(event);
    }

    static void requireTerminal(TaskStateEvent event, TaskAdmissionSealRequest seal, String workerId, int stageId) {
        var attempt = seal.getAttempt();
        var owner = attempt.getExecutionOwner();
        var authority = new TaskStateEvent.ReportAuthority(owner.getOwnerIncarnation(), owner.getFencingToken());
        if (!attempt.getQueryOrJobId().equals(event.queryId()) || !attempt.getTaskId().equals(event.taskId())
                || !workerId.equals(event.workerId()) || event.stageId() != stageId
                || event.reportSequence() <= 0 || !authority.equals(event.reportAuthority())
                || !event.context().equals(org.pangrova.coordinator.task.TaskJournalEventContext.create(
                        attempt, event.reportSequence(), event.context().timestampMs()))
                || !("FINISHED".equals(event.state()) || "FAILED".equals(event.state())
                        || "CANCELLED".equals(event.state()))) {
            throw new IllegalStateException("SQL task terminal differs from its original dispatch");
        }
    }


    private void originalPaimonDelete(CoordinatorTaskTracker tasks,org.pangrova.protocol.rest.task.SubmitTaskRequest request,
            org.pangrova.protocol.rest.task.TaskStatusReport report) {
        Pending pending;
        synchronized(outstanding){pending=outstanding.get(new Key(report.queryId(),report.taskId()));}
        // External catalogs without a PMW window keep their original path. They cannot enter the PMW Meta publisher.
        if(pending==null || !pending.window.originalPaimonMutation())return;
        var publication=tasks.requireOriginalPaimonDeleteResult(request,report);
        try {
            pending.drain(publication.canonicalStatus(),publication.writeResult().commitMetadata());
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot confirm original Paimon DELETE before query publication",failure);
        }
    }

    private void drain(TaskReport report) {
        Pending pending;
        synchronized (outstanding) {
            var attempt = report.getAttempt();
            pending = outstanding.get(new Key(attempt.getQueryOrJobId(), attempt.getTaskId()));
        }
        if (pending == null) return;
        try {
            pending.drain(report,null);
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot retain exact task window completion", failure);
        }
    }

    void retire(String execution) {
        synchronized (outstanding) {
            outstanding.entrySet().removeIf(entry -> entry.getKey().execution().equals(execution)
                    && entry.getValue().released);
            // Retirement frees only a local exclusion, not a provider object or a Meta slot.
            preparing.keySet().removeIf(key -> key.execution().equals(execution));
            paimon.remove(execution);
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
        private final String workerId;
        private final int stageId;
        private Permit permit;
        private TaskWindowMutationRequest openOriginal;
        private TaskWindowMutationRequest reserveOriginal;
        private TaskWindowMutationRequest dispatchOriginal;
        private boolean opened;
        private boolean reserved;
        private boolean dispatched;
        private TaskWindowMutationRequest terminal;
        private String terminalDigest;
        private TaskReport originalPaimonDrain;
        private org.pangrova.filesystem.api.object.ReservedObjectTransfer.Verified verifiedReport;
        private final boolean remote;
        private final PaimonGroup group;
        private volatile boolean released;

        private Pending(CoordinatorMetaRuntime runtime, TaskWindowRecovery windows, ReadTaskWindow window,
                TaskAdmissionSealRequest seal, String tenant, TaskWindowCustody custody, Permit permit, PaimonGroup group) {
            if (window.originalPaimonMutation()!=org.pangrova.protocol.catalog.PaimonMutationTaskContract.marked(permit.approval()))
                throw new SecurityException("Foreign signed DELETE window");
            this.group=group;
            this.permit = permit;
            this.remote = permit.event().issuance().drainIdentity().remoteShuffle();
            this.workerId = permit.event().workerId();
            this.stageId = permit.event().stageId();
            this.runtime = runtime;
            this.windows = windows;
            this.window = window;
            this.seal = seal;
            this.tenant = tenant;
            this.custody = custody;
        }

        synchronized void reserve() throws IOException {
            if (reserved) return;
            var selectedPermit = java.util.Objects.requireNonNull(permit, "Missing original read permit");
            selectedPermit.requireCurrent().run();
            var deadline = selectedPermit.deadline();
            var workflow = selectedPermit.workflow();
            if (!opened) {
                if (openOriginal == null) {
                    var open = window.open(operation(), deadline);
                    openOriginal = open.original();
                    submit(open, deadline, workflow);
                } else {
                    resolve(openOriginal, deadline, workflow);
                }
                opened = true;
            }
            if (reserveOriginal == null) {
                var reserve = window.reserve(operation(), deadline);
                reserveOriginal = reserve.original();
                submit(reserve, deadline, workflow);
            } else {
                resolve(reserveOriginal, deadline, workflow);
            }
            selectedPermit.requireCurrent().run();
            reserved = true;
        }

        synchronized ByteString dispatch(CoordinatorMetaRuntime selected, TaskAdmissionSealRequest original,
                WorkerInfo worker) throws IOException {
            if (dispatched || permit == null || group != null && !group.ready || runtime != selected || !seal.equals(original)
                    || remote && !org.pangrova.protocol.catalog.RemoteShuffleAdmission.targets(
                            permit.approval(), worker.copyTaskTlsPort())
                    || !workerId.equals(worker.workerId())
                    || !permit.event().issuance().workerHost().equals(worker.host())
                    || permit.event().issuance().workerHttpPort() != worker.httpPort()) {
                throw new IllegalStateException("Missing or changed original SQL task reservation");
            }
            var selectedPermit = permit;
            selectedPermit.requireCurrent().run();
            if (!reserved) reserve();
            var deadline = selectedPermit.deadline();
            // Once a dispatch operation is entered, the only recovery is an exact original receipt lookup.
            // No second mutation and no Worker approval can be delivered while the original is unresolved.
            if (dispatchOriginal == null) {
                var proposed = window.dispatch(operation(), deadline, worker.workerId(), worker.host(), worker.httpPort());
                dispatchOriginal = proposed.original();
                submit(proposed, deadline, selectedPermit.workflow());
            } else {
                resolve(dispatchOriginal, deadline, selectedPermit.workflow());
            }
            selectedPermit.requireCurrent().run();
            // Deliver the approval at most once, after the current exact owner and Worker have been rechecked.
            dispatched = true;
            permit = null;
            return selectedPermit.approval();
        }

        // The tracker notifies drain listeners only after report publication exits. The first
        // logical terminal may precede Native release and must never complete the durable slot.
        synchronized void requireDispatched(TaskStateEvent event) {
            if (!dispatched) throw new IllegalStateException("SQL task has not been dispatched");
            requireTerminal(event, seal, workerId, stageId);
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

        synchronized void drain(TaskReport report,byte[] originalPaimon) throws IOException {
            if (!dispatched || !report.getAttempt().equals(seal.getAttempt())) {
                throw new IllegalStateException("Drain does not name the original dispatched read");
            }
            if (released) {
                if (!report.getAttempt().equals(seal.getAttempt())) throw new IllegalStateException("Foreign retired task drain");
                if (window.originalPaimonMutation() && report.getState()==TaskState.TASK_STATE_FINISHED) {
                    if (!report.equals(originalPaimonDrain) && !Sha256Digests.sha256Hex(report.toByteArray()).equals(terminalDigest))
                        throw new IllegalStateException("Conflicting original Paimon DELETE drain");
                    return;
                }
            }
            if (window.originalPaimonMutation() && report.getState()==TaskState.TASK_STATE_FINISHED) {
                if (originalPaimon==null) throw new IllegalStateException("DELETE drain precedes its elected original result");
                originalPaimonDrain=org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(report);
                window.requireOriginalPaimonDelete(seal,report,originalPaimon);
            } else if (originalPaimon!=null) throw new IllegalStateException("Foreign Paimon original result");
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
                                output.revision(), output.sha256(), originalPaimon)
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
