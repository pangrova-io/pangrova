package org.pangrova.worker.task;

import org.pangrova.worker.enums.TaskAdmissionOwnerKind;
import org.pangrova.worker.enums.TaskAdmissionReason;
import org.pangrova.worker.exception.TaskAdmissionException;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.protocol.constants.TerminalReportDeliveryPolicy;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskRequest;

import java.security.MessageDigest;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Sole process-local admission authority, retaining compact identities until their deadline. Task
 * resource cleanup cannot reopen an admitted attempt. Locks protect only in-memory identities;
 * resource reservation, execution and waiting happen outside the registry lock.
 */
@ThreadSafe
final class TaskAdmissionRegistry {
    private static final int ADMISSION_DRAIN_TIMEOUT_SECONDS = 30;
    private final Map<String, Entry> entries = new HashMap<>();
    private final int capacity;
    private final Clock clock;
    private final LongSupplier nanoTime;
    private final AtomicInteger inFlightTaskCount = new AtomicInteger();
    // Advanced under entries before forgetting a drained admission or proving expired absence.
    private volatile long closedThroughDeadline;
    private boolean closed;
    private boolean membershipSuspended;

    TaskAdmissionRegistry(int capacity, Clock clock) {
        this(capacity, clock, System::nanoTime);
    }

    TaskAdmissionRegistry(int capacity, Clock clock, LongSupplier nanoTime) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Admission capacity must be positive");
        }
        this.capacity = capacity;
        this.clock = java.util.Objects.requireNonNull(clock, "clock");
        this.nanoTime = java.util.Objects.requireNonNull(nanoTime, "nanoTime");
    }

    Reservation reserve(TaskRequest request, String workerTaskId) {
        return reserve(request.getAttempt(), request.getDeadlineEpochMs(),
                CanonicalTaskAdmissionSeals.digest(request), workerTaskId, TaskAdmissionOwnerKind.NATIVE_EXECUTION);
    }

    Reservation reserveSourcePreparation(TaskAdmissionSealRequest authority) {
        CanonicalTaskAdmissionSeals.validate(authority, authority.getAttempt().getTaskId());
        return reserve(authority.getAttempt(), authority.getDeadlineEpochMs(),
                authority.getCanonicalRequestChecksum().getDigest().toByteArray(), "",
                TaskAdmissionOwnerKind.SOURCE_PREPARATION);
    }

    /** Materialization runs inside the original Native admission, before its JNI handle exists. */
    void requireActiveRetainedFileCopy(TaskAdmissionSealRequest seal) {
        synchronized (entries) {
            var entry = entries.get(seal.getAttempt().getTaskId());
            if (entry == null || entry.ownerKind != TaskAdmissionOwnerKind.NATIVE_EXECUTION
                    || entry.sealed || entry.noOwnerExited || entry.drainReceipt != null) {
                throw new IllegalStateException("Retained FILE no longer has a live original task");
            }
            requireSealMatch(entry, seal);
            requireUnexpired(entry.deadline);
        }
    }

    Reservation reserveRetainedStageFileRead(TaskAdmissionSealRequest authority) {
        CanonicalTaskAdmissionSeals.validate(authority, authority.getAttempt().getTaskId());
        return reserve(authority.getAttempt(), authority.getDeadlineEpochMs(),
                authority.getCanonicalRequestChecksum().getDigest().toByteArray(), "",
                TaskAdmissionOwnerKind.RETAINED_STAGE_FILE_READ);
    }

    /** The private JVM reader can settle only after its exact source and provider have joined. */
    void retainedStageFileReadJoined(TaskAdmissionSealRequest authority, TaskReport result) {
        TaskReport compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(result);
        synchronized (entries) {
            var entry = entries.get(authority.getAttempt().getTaskId());
            if (entry == null || entry.ownerKind != TaskAdmissionOwnerKind.RETAINED_STAGE_FILE_READ
                    || !entry.handedOff || !entry.attempt.equals(compact.getAttempt())) {
                throw new IllegalStateException("Retained Stage FILE read has no original joined Worker task");
            }
            requireSealMatch(entry, authority);
            if (compact.getExecutionDrainState() != ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED
                    && !compact.equals(CanonicalTaskAdmissionSeals.closedWithoutOwner(authority))) {
                throw new IllegalArgumentException("Retained Stage FILE read has no joined JVM receipt");
            }
            if (entry.drainReceipt != null) {
                if (!entry.drainReceipt.equals(compact)) {
                    throw new IllegalStateException("Original retained Stage FILE drain changed");
                }
                return;
            }
            entry.sealed = true;
            closeOwnership(entry);
            entry.drainReceipt = compact;
            entry.drainRecordedNanos = nanoTime.getAsLong();
        }
    }

    Reservation reserveRecordedLancePlanning(TaskAdmissionSealRequest authority) {
        return reserveLanceMaintenance(authority, TaskAdmissionOwnerKind.RECORDED_LANCE_PLANNING);
    }

    Reservation reserveLanceMaintenance(TaskAdmissionSealRequest authority, TaskAdmissionOwnerKind kind) {
        CanonicalTaskAdmissionSeals.validate(authority, authority.getAttempt().getTaskId());
        return reserve(authority.getAttempt(), authority.getDeadlineEpochMs(),
                authority.getCanonicalRequestChecksum().getDigest().toByteArray(), "",
                kind);
    }

    void bindRecordedPlanningCancellation(TaskAdmissionSealRequest seal, Runnable cancel) {
        bindLanceMaintenanceCancellation(seal, TaskAdmissionOwnerKind.RECORDED_LANCE_PLANNING, cancel);
    }

    void bindLanceMaintenanceCancellation(TaskAdmissionSealRequest seal, TaskAdmissionOwnerKind kind, Runnable cancel) {
        boolean alreadySealed;
        synchronized (entries) {
            var entry = entries.get(seal.getAttempt().getTaskId());
            if (entry == null || entry.ownerKind != kind
                    || !entry.handedOff || entry.drainReceipt != null || entry.recordedPlanningCancellation != null) {
                throw new IllegalStateException("No active original recorded planning owner");
            }
            requireSealMatch(entry, seal);
            alreadySealed = entry.sealed;
            if (!alreadySealed) entry.recordedPlanningCancellation = cancel;
        }
        if (alreadySealed) cancel.run();
    }

    boolean cancelRecordedPlanning(TaskAdmissionSealRequest seal) {
        return cancelLanceMaintenance(seal);
    }

    boolean cancelLanceMaintenance(TaskAdmissionSealRequest seal) {
        Runnable cancel;
        synchronized (entries) {
            var entry = entries.get(seal.getAttempt().getTaskId());
            if (entry == null || (entry.ownerKind != TaskAdmissionOwnerKind.RECORDED_LANCE_PLANNING
                    && entry.ownerKind != TaskAdmissionOwnerKind.RECORDED_LANCE_FINALIZATION)) {
                return false;
            }
            requireSealMatch(entry, seal);
            if (!entry.sealed) throw new IllegalStateException("Original recorded planner has not been sealed");
            cancel = entry.recordedPlanningCancellation;
        }
        if (cancel != null) cancel.run();
        return true;
    }

    /** Retains exit only after the synchronous private planner has actually joined and closed its Native owner. */
    void recordedLancePlanningJoined(TaskAdmissionSealRequest authority, TaskReport receipt) {
        lanceMaintenanceJoined(authority, TaskAdmissionOwnerKind.RECORDED_LANCE_PLANNING, receipt);
    }

    void lanceMaintenanceJoined(TaskAdmissionSealRequest authority, TaskAdmissionOwnerKind kind, TaskReport receipt) {
        TaskReport compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(receipt);
        synchronized (entries) {
            Entry entry = entries.get(authority.getAttempt().getTaskId());
            if (entry == null || entry.ownerKind != kind
                    || !entry.handedOff || !authority.getAttempt().equals(compact.getAttempt())) {
                throw new IllegalStateException("Recorded Lance planning has no original joined owner");
            }
            requireSealMatch(entry, authority);
            if (entry.drainReceipt != null) {
                if (!entry.drainReceipt.equals(compact)) {
                    throw new IllegalStateException("Recorded Lance planning exit receipt changed");
                }
                return;
            }
            if (compact.getExecutionDrainState()
                    != org.pangrova.protocol.v2.ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED) {
                throw new IllegalArgumentException("Recorded Lance planning requires actual Native release evidence");
            }
            entry.sealed = true;
            closeOwnership(entry);
            entry.recordedPlanningCancellation = null;
            entry.drainReceipt = compact;
            entry.drainRecordedNanos = nanoTime.getAsLong();
        }
    }

    private Reservation reserve(TaskAttemptId attempt, long deadline, byte[] digest, String workerTaskId,
                                TaskAdmissionOwnerKind ownerKind) {
        requireUnexpired(deadline);
        String taskId = attempt.getTaskId();
        if (taskId.isBlank()) throw new IllegalArgumentException("Canonical task identity is required");
        synchronized (entries) {
            requireOpen();
            long now = admissionTime();
            requireUnexpired(deadline, now);
            Entry current = entries.get(taskId);
            if (current != null) {
                if (!MessageDigest.isEqual(current.digest, digest)) {
                    throw new TaskAdmissionException(
                            TaskAdmissionReason.IDENTITY_CONFLICT,
                            "Canonical task identity was reused with a different request: "
                                    + taskId);
                }
                if (current.sealed) {
                    throw new TaskAdmissionException(
                            TaskAdmissionReason.SEALED,
                            "Exact task admission is sealed: " + taskId);
                }
                if (current.ownerKind != ownerKind) {
                    throw new TaskAdmissionException(TaskAdmissionReason.IDENTITY_CONFLICT,
                            "Canonical task identity was reused for a different execution owner kind: " + taskId);
                }
                return new Reservation(taskId, current, false);
            }
            ensureCapacity(now);
            Entry added =
                    new Entry(
                            digest,
                            workerTaskId,
                            deadline,
                            attempt, ownerKind);
            Reservation reservation = new Reservation(taskId, added, true);
            entries.put(taskId, added);
            inFlightTaskCount.incrementAndGet();
            return reservation;
        }
    }

    Optional<PreparationTerminal> preparationTerminal(TaskAdmissionSealRequest authority) {
        synchronized (entries) {
            Entry entry = entries.get(authority.getAttempt().getTaskId());
            if (entry == null || entry.ownerKind != TaskAdmissionOwnerKind.SOURCE_PREPARATION) return Optional.empty();
            requireSealMatch(entry, authority);
            return Optional.ofNullable(entry.preparationTerminal);
        }
    }

    boolean isSourcePreparation(TaskAdmissionSealRequest authority) {
        synchronized (entries) {
            Entry entry = entries.get(authority.getAttempt().getTaskId());
            if (entry == null || entry.ownerKind != TaskAdmissionOwnerKind.SOURCE_PREPARATION) return false;
            requireSealMatch(entry, authority);
            return true;
        }
    }

    void preparationFinished(TaskAdmissionSealRequest authority, TaskReport receipt,
                             org.pangrova.protocol.v2.SourcePreparationResult result) {
        TaskReport compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(receipt);
        synchronized (entries) {
            Entry entry = entries.get(authority.getAttempt().getTaskId());
            if (entry == null || entry.ownerKind != TaskAdmissionOwnerKind.SOURCE_PREPARATION) {
                throw new IllegalStateException("Preparation admission is absent");
            }
            requireSealMatch(entry, authority);
            entry.sealed = true;
            closeOwnership(entry);
            entry.noOwnerExited = true;
            entry.drainReceipt = compact;
            entry.preparationTerminal = new PreparationTerminal(
                    result.getUsage(), result.getError(), result.hasSource());
        }
    }

    record PreparationTerminal(org.pangrova.protocol.v2.ResourceUsage usage,
                               org.pangrova.protocol.v2.ExecutionError error, boolean succeeded) {}

    boolean knownIdentity(TaskAdmissionSealRequest request) {
        synchronized (entries) {
            Entry entry = entries.get(request.getAttempt().getTaskId());
            if (entry == null) {
                return false;
            }
            requireSealMatch(entry, request);
            return true;
        }
    }

    SealStatus seal(TaskAdmissionSealRequest request, boolean requireKnownIfUnexpired) {
        String taskId = request.getAttempt().getTaskId();
        byte[] digest = request.getCanonicalRequestChecksum().getDigest().toByteArray();
        synchronized (entries) {
            Entry entry = entries.get(taskId);
            if (entry == null) {
                long deadline = request.getDeadlineEpochMs();
                long now = admissionTime();
                if (deadline <= now) {
                    // No live owner remains and the exact request cannot reenter after a clock rollback.
                    closeThrough(deadline);
                    return new SealStatus("", false, true, Optional.empty());
                }
                if (requireKnownIfUnexpired) {
                    throw new TaskAdmissionException(
                            TaskAdmissionReason.IDENTITY_CONFLICT,
                            "Exact admission is absent and its deadline has not expired: " + taskId);
                }
                ensureCapacity(now);
                entry = new Entry(digest, "", deadline, request.getAttempt(),
                        TaskAdmissionOwnerKind.SEALED_WITHOUT_OWNER);
                entry.sealed = true;
                entry.noOwnerExited = true;
                entry.admitted.complete("");
                entries.put(taskId, entry);
            } else {
                requireSealMatch(entry, request);
                entry.sealed = true;
            }
            return new SealStatus(
                    entry.handedOff ? entry.workerTaskId : "",
                    entry.noOwnerExited,
                    false,
                    Optional.ofNullable(entry.drainReceipt));
        }
    }

    private static void requireSealMatch(Entry entry, TaskAdmissionSealRequest request) {
        if (!MessageDigest.isEqual(
                        entry.digest,
                        request.getCanonicalRequestChecksum().getDigest().toByteArray())
                || entry.deadline != request.getDeadlineEpochMs()
                || !entry.attempt.equals(request.getAttempt())) {
            throw new TaskAdmissionException(
                    TaskAdmissionReason.IDENTITY_CONFLICT,
                    "Admission seal does not match the issued task: "
                            + request.getAttempt().getTaskId());
        }
    }

    void retainDrainReceipt(String workerTaskId, TaskReport receipt, long deadline) {
        TaskReport compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(receipt);
        synchronized (entries) {
            Entry entry = entries.get(compact.getAttempt().getTaskId());
            if (entry == null && deadlineExpired(deadline)) {
                return;
            }
            if (entry == null
                    || !entry.workerTaskId.equals(workerTaskId)
                    || entry.deadline != deadline || entry.ownerKind != TaskAdmissionOwnerKind.NATIVE_EXECUTION
                    || !entry.attempt.equals(compact.getAttempt())) {
                throw new IllegalStateException(
                        "Drain receipt does not own its exact admitted task");
            }
            if (entry.drainReceipt != null) {
                if (!entry.drainReceipt.equals(compact)) {
                    throw new IllegalStateException("Exact execution drain evidence changed after first acceptance");
                }
                return;
            }
            closeOwnership(entry);
            entry.drainReceipt = compact;
            entry.drainRecordedNanos = nanoTime.getAsLong();
        }
    }

    private void ensureCapacity(long now) {
        if (entries.size() < capacity) {
            return;
        }
        entries.values().removeIf(entry -> retireExpired(entry, now));
        if (entries.size() >= capacity) {
            throw new TaskAdmissionException(
                    TaskAdmissionReason.CAPACITY,
                    "Task admission identity limit reached: " + capacity);
        }
    }

    record SealStatus(String workerTaskId, boolean noOwnerExited,
                      boolean expiredAbsent, Optional<TaskReport> receipt) {
        Optional<TaskReport> exitReceipt(TaskAdmissionSealRequest request) {
            if (receipt.isPresent()) return receipt;
            if (expiredAbsent) return Optional.of(CanonicalTaskAdmissionSeals.expiredWithoutLiveOwner(request));
            if (noOwnerExited) return Optional.of(CanonicalTaskAdmissionSeals.closedWithoutOwner(request));
            return Optional.empty();
        }
    }

    private boolean retireExpired(Entry entry, long now) {
        if (entry.deadline > now || !entry.admitted.isDone()
                || (!entry.noOwnerExited && entry.drainReceipt == null)) {
            return false;
        }
        closeThrough(entry.deadline);
        // Expiry forbids execution. The exact physical exit must still be replayable while the
        // terminal reporter can retry. Duplicate observations never restart this bounded window.
        return entry.ownerKind == TaskAdmissionOwnerKind.SOURCE_PREPARATION || entry.drainReceipt == null
                || nanoTime.getAsLong() - entry.drainRecordedNanos
                        >= TerminalReportDeliveryPolicy.ACK_RETENTION.toNanos();
    }

    private void closeThrough(long deadline) {
        closedThroughDeadline = Math.max(closedThroughDeadline, deadline);
    }

    private long admissionTime() {
        return Math.max(clock.millis(), closedThroughDeadline);
    }

    boolean deadlineExpired(long deadline) {
        return deadline <= admissionTime();
    }

    void requireUnexpired(long deadline) {
        requireUnexpired(deadline, admissionTime());
    }

    private static void requireUnexpired(long deadline, long now) {
        if (deadline <= now) {
            throw new TaskAdmissionException(
                    TaskAdmissionReason.EXPIRED, "Task admission deadline has expired");
        }
    }

    String resolve(String canonicalTaskId) {
        synchronized (entries) {
            Entry entry = entries.get(canonicalTaskId);
            return entry == null
                            || entry.ownerKind != TaskAdmissionOwnerKind.NATIVE_EXECUTION
                            || entry.workerTaskId.isEmpty()
                            || !entry.handedOff
                    ? null
                    : entry.workerTaskId;
        }
    }

    String resolveRuntimeFilterAttempt(TaskAttemptId attempt) {
        synchronized (entries) {
            Entry entry = entries.get(attempt.getTaskId());
            if (entry == null || entry.sealed || entry.drainReceipt != null || !entry.handedOff
                    || entry.ownerKind != TaskAdmissionOwnerKind.NATIVE_EXECUTION || !entry.attempt.equals(attempt)
                    || entry.deadline <= admissionTime()) {
                return null;
            }
            return entry.workerTaskId;
        }
    }

    void removeExpired(String canonicalTaskId, String workerTaskId) {
        synchronized (entries) {
            Entry entry = entries.get(canonicalTaskId);
            if (entry != null
                    && entry.workerTaskId.equals(workerTaskId)
                    && retireExpired(entry, admissionTime())) {
                entries.remove(canonicalTaskId, entry);
            }
        }
    }

    int inFlightTaskCount() {
        return inFlightTaskCount.get();
    }

    // Called under entries before publishing the first physical exit for an owned reservation.
    private void closeOwnership(Entry entry) {
        if (!entry.noOwnerExited && entry.drainReceipt == null) {
            inFlightTaskCount.decrementAndGet();
        }
    }

    int size() {
        synchronized (entries) {
            return entries.size();
        }
    }

    /** Permanently seals new reservations/publication without joining the current callback. */
    /** Read-only observation; actual admission still owns the checked reservation. */
    boolean acceptingAdmissions() {
        synchronized (entries) {
            return !closed && !membershipSuspended;
        }
    }

    /** Suspend new reservations/publication under the existing admission lock, not physical retirement. */
    void suspendMembership() {
        synchronized (entries) {
            membershipSuspended = true;
        }
    }

    /** Only the membership callback can reopen temporary admission; permanent shutdown cannot be undone. */
    void resumeMembership() {
        synchronized (entries) {
            if (closed) throw new IllegalStateException("Permanently closed task admission cannot resume");
            membershipSuspended = false;
        }
    }

    void closeAdmissions() {
        synchronized (entries) {
            closed = true;
        }
    }

    void sealAndAwaitAdmissions() {
        CompletableFuture<Void> pending;
        synchronized (entries) {
            closed = true;
            pending =
                    CompletableFuture.allOf(
                            entries.values().stream()
                                    // Handed-off tasks are joined by their lifecycle owners.
                                    .filter(entry -> !entry.handedOff && !entry.admitted.isDone())
                                    .map(entry -> entry.admitted.handle((result, failure) -> null))
                                    .toArray(CompletableFuture[]::new));
        }
        try {
            pending.get(ADMISSION_DRAIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while draining task admissions", failure);
        } catch (ExecutionException | TimeoutException failure) {
            throw new IllegalStateException("Task admissions have not physically drained", failure);
        }
    }

    private void requireOpen() {
        if (closed || membershipSuspended) {
            throw new TaskAdmissionException(TaskAdmissionReason.CLOSED,
                    closed ? "Task admission is closed" : "Worker membership is not confirmed");
        }
    }

    final class Reservation implements TaskManager.TaskAdmission {
        private final String taskId;
        private final Entry entry;
        private final boolean first;

        private Reservation(String taskId, Entry entry, boolean first) {
            this.taskId = taskId;
            this.entry = entry;
            this.first = first;
        }

        @Override
        public boolean first() {
            return first;
        }

        String workerTaskId() {
            return entry.workerTaskId;
        }

        @Override
        public boolean completed() {
            return entry.admitted.isDone();
        }

        @Override
        public java.util.concurrent.CompletionStage<String> completion() {
            return entry.admitted.minimalCompletionStage();
        }

        void checkCanPublish() {
            synchronized (entries) {
                requireOpen();
                requireUnexpired(entry.deadline);
                requireUnsealed();
            }
        }

        void publish(Runnable publication) {
            synchronized (entries) {
                requireOpen();
                requireUnexpired(entry.deadline);
                requireUnsealed();
                publication.run();
            }
        }

        // Source preparation and pre-start fixtures have no separate endpoint setup.
        void admitted() {
            handOff();
            entry.admitted.complete(entry.workerTaskId);
        }

        void handOff() {
            synchronized (entries) {
                requireOpen();
                requireUnexpired(entry.deadline);
                requireUnsealed();
                entry.handedOff = true;
            }
        }

        void completeTaskSetup() {
            synchronized (entries) {
                requireUnexpired(entry.deadline);
                requireUnsealed();
            }
            entry.admitted.complete(entry.workerTaskId);
        }

        private void requireUnsealed() {
            if (entry.sealed) {
                throw new TaskAdmissionException(
                        TaskAdmissionReason.SEALED,
                        "Exact task admission is sealed: " + taskId);
            }
        }

        void failAfterHandoff(Throwable failure) {
            entry.admitted.completeExceptionally(failure);
        }

        void rejectedBeforeOwnership(Throwable failure) {
            synchronized (entries) {
                closeOwnership(entry);
                entry.noOwnerExited = true;
                if (!entry.sealed) {
                    entries.remove(taskId, entry);
                }
            }
            entry.admitted.completeExceptionally(failure);
        }

        String awaitAdmission() {
            long now = admissionTime();
            requireUnexpired(entry.deadline, now);
            try {
                return entry.admitted.get(entry.deadline - now, TimeUnit.MILLISECONDS);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(
                        "Interrupted while awaiting task admission: " + taskId, failure);
            } catch (TimeoutException failure) {
                throw new TaskAdmissionException(
                        TaskAdmissionReason.EXPIRED,
                        "Task admission deadline expired while awaiting its owner: " + taskId);
            } catch (ExecutionException failure) {
                if (failure.getCause() instanceof RuntimeException error) {
                    throw error;
                }
                if (failure.getCause() instanceof Error error) {
                    throw error;
                }
                throw new IllegalStateException(
                        "Task admission failed: " + taskId, failure.getCause());
            }
        }
    }

    private static final class Entry {
        private final byte[] digest;
        private final String workerTaskId;
        private final long deadline;
        private final TaskAttemptId attempt;
        private final TaskAdmissionOwnerKind ownerKind;
        private final CompletableFuture<String> admitted = new CompletableFuture<>();
        private boolean sealed;
        private boolean noOwnerExited;
        private boolean handedOff;
        private Runnable recordedPlanningCancellation;
        private TaskReport drainReceipt;
        private long drainRecordedNanos;
        private PreparationTerminal preparationTerminal;

        private Entry(byte[] digest, String workerTaskId, long deadline, TaskAttemptId attempt,
                TaskAdmissionOwnerKind ownerKind) {
            this.digest = digest;
            this.workerTaskId = java.util.Objects.requireNonNull(workerTaskId, "workerTaskId");
            this.deadline = deadline;
            this.attempt = attempt;
            this.ownerKind = java.util.Objects.requireNonNull(ownerKind, "ownerKind");
        }
    }
}
