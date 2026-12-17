package org.pangrova.coordinator.query.stage;

import org.pangrova.query.api.enums.StageState;

import org.pangrova.query.api.stage.StageRetryPolicy;
import org.pangrova.query.stage.StageStateMachine;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.shuffle.api.ShuffleHandle;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.query.api.stage.StageCompletionCallback.BuildKeyRange;
import org.pangrova.shuffle.api.ShufflePublication;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Stage entity: wraps an immutable {@link StageNode} plan with a
 * {@link StageStateMachine}, task tracking, and retry policy.
 *
 * <p>Thread-safe: task tracking uses ConcurrentHashMap; retry count uses AtomicInteger.</p>
 */
@ThreadSafe
public final class Stage {

    private static final Logger LOG = LoggerFactory.getLogger(Stage.class);

    private final ReentrantLock lifecycleLock = new ReentrantLock();
    private final StageNode plan;
    private final StageStateMachine stateMachine;
    private final Set<String> taskIds = ConcurrentHashMap.newKeySet();
    private final Set<String> finishedTaskIds = ConcurrentHashMap.newKeySet();
    private final Set<String> failedTaskIds = ConcurrentHashMap.newKeySet();
    private final StageRetryPolicy retryPolicy;
    private final AtomicInteger retryCount = new AtomicInteger(0);
    /**
     * Generation counter for retry isolation. Incremented on each retry attempt.
     * Task callbacks carry the generation at dispatch time; stale callbacks
     * (generation mismatch) are silently discarded to prevent cross-attempt pollution.
     */
    private final AtomicInteger attemptGeneration = new AtomicInteger(0);
    private volatile QueryFailure lastError;
    private volatile ShuffleHandle shuffleHandle;
    private volatile long shufflePlanEpoch;
    private volatile ShuffleCommitReceipt shuffleReceipt;
    private volatile org.pangrova.protocol.v2.ExecutionOwnerIdentity shuffleExecutionOwner;
    private volatile ShuffleInputLayout shuffleInputs;

    /** Per-task retry counters for task-level retry before stage-level retry. */
    private final ConcurrentHashMap<String, AtomicInteger> taskRetryCounters =
            new ConcurrentHashMap<>();
    /** Protected by lifecycleLock. State listeners run after this lock is released. */
    private boolean terminalDecisionClaimed;
    private boolean clientResultPublished;
    private boolean replayUnsafeWrite;
    private boolean consumerAdmitted;
    private Map<Integer, BuildKeyRangeUnion> buildKeyRanges;
    private Map<Integer, List<BuildKeyRange>> completedBuildKeyRanges;
    private int buildKeyReports;

    /** Pins this generation when a consumer begins to bind its issued producer records. */
    public boolean admitDownstream() {
        return admitDownstream(List.of(this));
    }

    /** Bind all producer generations or leave all untouched, even for an N-way fan-in. */
    static boolean admitDownstream(List<Stage> producers) {
        if (producers.isEmpty()) return true;
        var ordered = producers.stream().distinct().sorted(Comparator.comparingInt(Stage::stageId)).toList();
        // Only stages in this DAG participate. Use its stable stage order to serialize overlapping admissions.
        int acquired = 0;
        try {
            for (Stage producer : ordered) {
                producer.lifecycleLock.lock();
                acquired++;
            }
            for (Stage producer : ordered) {
                if (!producer.readyForAdmission()) return false;
            }
            for (Stage producer : ordered) {
                producer.consumerAdmitted = true;
            }
            return true;
        } finally {
            for (int i = acquired - 1; i >= 0; i--) {
                ordered.get(i).lifecycleLock.unlock();
            }
        }
    }

    private boolean readyForAdmission() {
        if (terminalDecisionClaimed && !failedTaskIds.isEmpty()) return false;
        StageState state = stateMachine.getState();
        return (state == StageState.RUNNING || state == StageState.FLUSHING || state == StageState.FINISHED)
                && hasExchangeReadyForConsumers();
    }

    /** Freeze the physical cohort before allocating its shuffle output or issuing any task. */
    public void freezeShuffleInputs(ShuffleInputLayout inputs) {
        lifecycleLock.lock();
        try {
            if (!inputs.consumers().isEmpty() && inputs.originalCount() != plan.parallelism()) {
                throw new IllegalArgumentException("Adaptive inputs must cover the original stage partitions");
            }
            if (shuffleInputs != null && !shuffleInputs.equals(inputs)) {
                throw new IllegalStateException("A stage retry cannot change its admitted input ranges");
            }
            shuffleInputs = inputs;
        } finally {
            lifecycleLock.unlock();
        }
    }

    public boolean hasFrozenShuffleInputs() {
        return shuffleInputs != null;
    }

    public ShuffleInputLayout shuffleInputs() {
        var inputs = shuffleInputs;
        return inputs == null ? ShuffleInputLayout.DEFAULT : inputs;
    }

    public int physicalTaskCount() {
        var consumers = shuffleInputs().consumers();
        return consumers.isEmpty() ? plan.parallelism() : consumers.size();
    }

    /** A client can already hold this endpoint; transparent retries cannot redirect a Flight stream. */
    public void markClientResultPublished() {
        lifecycleLock.lock();
        try {
            clientResultPublished = true;
        } finally {
            lifecycleLock.unlock();
        }
    }

    /** Previously collected write fragments are keyed by physical attempt. They cannot be replayed as a set. */
    public void markWriteAttempt() {
        lifecycleLock.lock();
        try {
            replayUnsafeWrite = true;
        } finally {
            lifecycleLock.unlock();
        }
    }

    public Stage(StageNode plan, StageStateMachine stateMachine, StageRetryPolicy retryPolicy) {
        this.plan = checkNotNull(plan, "plan must not be null");
        this.stateMachine = checkNotNull(stateMachine, "stateMachine must not be null");
        this.retryPolicy = checkNotNull(retryPolicy, "retryPolicy must not be null");
    }

    /** Convenience factory: creates Stage with default retry policy. */
    public static Stage create(StageNode plan, String queryId) {
        String stageId = String.valueOf(plan.stageId());
        StageStateMachine sm = new StageStateMachine(stageId, queryId);
        return new Stage(plan, sm, StageRetryPolicy.DEFAULT);
    }

    /** Register a task ID belonging to this Stage. */
    public void addTaskId(String taskId) {
        lifecycleLock.lock();
        try {
            checkNotNull(taskId, "taskId must not be null");
            taskIds.add(taskId);
        } finally {
            lifecycleLock.unlock();
        }
    }

    /**
     * Called when a task in this Stage finishes successfully.
     * Callbacks from stale generations (prior retry attempts) are discarded.
     * If all tasks are finished, transitions the Stage to FLUSHING then FINISHED.
     *
     * @param taskId     the finished task
     * @param generation the attempt generation at dispatch time
     */
    public void onTaskFinished(String taskId, int generation) {
        onTaskFinished(taskId, generation, null);
    }

    /** Merges the winning summary under the same generation fence as the terminal task. */
    public boolean onTaskFinished(String taskId, int generation, Map<Integer, List<BuildKeyRange>> ranges) {
        return applyTaskReport(taskId, generation, true, null, ranges);
    }

    /** Returns a bounded per-column union for a complete cohort, or null if any summary is absent. */
    public Map<Integer, List<BuildKeyRange>> completeBuildKeyRanges() {
        lifecycleLock.lock();
        try {
            return completedBuildKeyRanges == null ? null : Map.copyOf(completedBuildKeyRanges);
        } finally {
            lifecycleLock.unlock();
        }
    }

    private void addBuildKeyReport(Map<Integer, List<BuildKeyRange>> ranges) {
        // A missing report cannot be repaired by another attempt or generation.
        if (buildKeyReports != finishedTaskIds.size()) return;
        if (ranges == null || ranges.isEmpty()
                || (buildKeyRanges != null && !buildKeyRanges.keySet().equals(ranges.keySet()))) {
            buildKeyRanges = null;
            return;
        }
        if (buildKeyRanges == null) buildKeyRanges = new HashMap<>();
        ranges.forEach((ordinal, bounds) -> buildKeyRanges
                .computeIfAbsent(ordinal, ignored -> new BuildKeyRangeUnion()).addAll(bounds));
        buildKeyReports++;
    }

    private void finishBuildKeyReports(boolean success) {
        if (success && buildKeyRanges != null && buildKeyReports == taskIds.size()) {
            Map<Integer, List<BuildKeyRange>> union = new HashMap<>();
            buildKeyRanges.forEach((ordinal, ranges) -> union.put(ordinal, ranges.snapshot()));
            completedBuildKeyRanges = Map.copyOf(union);
        }
        buildKeyRanges = null;
    }

    /** Convenience overload for callers that do not track generation (defaults to current). */
    public void onTaskFinished(String taskId) {
        onTaskFinished(taskId, attemptGeneration.get());
    }

    /**
     * Called when a task in this Stage fails.
     * Callbacks from stale generations (prior retry attempts) are discarded.
     *
     * @param taskId     the failed task
     * @param error      error detail
     * @param generation the attempt generation at dispatch time
     */
    public void onTaskFailed(String taskId, QueryFailure error, int generation) {
        applyTaskReport(taskId, generation, false, error, null);
    }

    private boolean applyTaskReport(String taskId, int generation, boolean success, QueryFailure error,
            Map<Integer, List<BuildKeyRange>> ranges) {
        checkNotNull(taskId, "taskId must not be null");
        boolean allSucceeded;
        lifecycleLock.lock();
        try {
            if (generation != attemptGeneration.get() || !taskIds.contains(taskId) || terminalDecisionClaimed
                    || finishedTaskIds.contains(taskId) || failedTaskIds.contains(taskId)) return false;
            if (success) {
                addBuildKeyReport(ranges);
                finishedTaskIds.add(taskId);
            } else {
                failedTaskIds.add(taskId);
                lastError = error;
            }
            if (!allTasksReported()) return true;
            terminalDecisionClaimed = true;
            allSucceeded = failedTaskIds.isEmpty();
            finishBuildKeyReports(allSucceeded);
        } finally {
            lifecycleLock.unlock();
        }
        // State listeners can retire the query, dispatch the next stage or synchronously retry.
        if (allSucceeded) {
            if (stateMachine.tryTransitionTo(StageState.FLUSHING)) stateMachine.tryTransitionTo(StageState.FINISHED);
        } else {
            stateMachine.tryTransitionTo(StageState.FAILED);
        }
        return true;
    }

    /** Convenience overload for callers that do not track generation (defaults to current). */
    public void onTaskFailed(String taskId, QueryFailure error) {
        onTaskFailed(taskId, error, attemptGeneration.get());
    }

    /** Advances only a classified failed generation whose output has not been bound to a reader. */
    public boolean tryRestartFailedGeneration(int generation, int maxRetries, String expectedErrorCode) {
        lifecycleLock.lock();
        try {
            if (clientResultPublished || replayUnsafeWrite || consumerAdmitted
                    || generation != attemptGeneration.get() || stateMachine.getState() != StageState.FAILED
                    || retryCount.get() >= maxRetries || !retryPolicy.canRetry(retryCount.get())
                    || lastError == null || !expectedErrorCode.equals(lastError.errorCode()) || !stateMachine.reset()) {
                return false;
            }
            terminalDecisionClaimed = false;
            lastError = null;
            retryCount.incrementAndGet();
            attemptGeneration.incrementAndGet();
            finishedTaskIds.clear();
            buildKeyRanges = null;
            completedBuildKeyRanges = null;
            buildKeyReports = 0;
            failedTaskIds.clear();
            taskIds.clear();
            taskRetryCounters.clear();
            return true;
        } finally {
            lifecycleLock.unlock();
        }
    }

    /**
     * Reserves one task slot for a retry of {@code failedTaskId} before the
     * replacement is dispatched. The stage keeps the same size, so a report for
     * the dead task can no longer complete (or fail) the stage prematurely.
     *
     * <p>Unlike a whole-stage restart this does not increment the stage
     * generation or clear sibling state: only one logical task is being
     * replaced, not the whole stage. The retry budget follows the lineage by
     * transferring the counter to the new id.</p>
     *
     * @return true when the slot was swapped; false when the budget is exhausted
     *         or the failed id is not owned by this stage
     */
    public boolean tryPrepareTaskRetry(
            String failedTaskId, String retryTaskId, int maxRetries) {
        lifecycleLock.lock();
        try {
            checkNotNull(failedTaskId, "failedTaskId must not be null");
            checkNotNull(retryTaskId, "retryTaskId must not be null");
            if (maxRetries < 0) {
                throw new IllegalArgumentException("maxRetries must not be negative");
            }
            if (clientResultPublished || replayUnsafeWrite || terminalDecisionClaimed || stateMachine.isTerminal()
                    || finishedTaskIds.contains(failedTaskId)
                    || failedTaskIds.contains(failedTaskId) || taskIds.contains(retryTaskId) || !taskIds.contains(
                            failedTaskId)) {
                return false;
            }
            AtomicInteger counter = taskRetryCounters.computeIfAbsent(failedTaskId, ignored -> new AtomicInteger());
            if (counter.get() >= maxRetries || !taskIds.remove(failedTaskId)) {
                return false;
            }
            counter.incrementAndGet();
            taskRetryCounters.remove(failedTaskId);
            failedTaskIds.remove(failedTaskId);
            finishedTaskIds.remove(failedTaskId);
            taskIds.add(retryTaskId);
            taskRetryCounters.put(retryTaskId, counter);
            LOG.info("event=stage_task_retry_prepared stageId={} failedTaskId={} retryTaskId={} used={} max={}",
                    stageId(), failedTaskId, retryTaskId, counter.get(), maxRetries);
            return true;
        } finally {
            lifecycleLock.unlock();
        }
    }

    /** Reverts an uncommitted {@link #tryPrepareTaskRetry} after dispatch failed. */
    public boolean rollbackTaskRetry(String failedTaskId, String retryTaskId) {
        lifecycleLock.lock();
        try {
            if (terminalDecisionClaimed || finishedTaskIds.contains(retryTaskId) || failedTaskIds.contains(retryTaskId)
                    || !taskIds.remove(retryTaskId)) {
                return false;
            }
            AtomicInteger counter = taskRetryCounters.remove(retryTaskId);
            if (counter != null) {
                counter.decrementAndGet();
                taskRetryCounters.put(failedTaskId, counter);
            }
            taskIds.add(failedTaskId);
            LOG.info("event=stage_task_retry_rolled_back stageId={} failedTaskId={} retryTaskId={}",
                    stageId(), failedTaskId, retryTaskId);
            return true;
        } finally {
            lifecycleLock.unlock();
        }
    }

    /** Returns the current attempt generation for dispatch-time capture. */
    public int currentGeneration() {
        return attemptGeneration.get();
    }

    public StageNode plan() {
        return plan;
    }

    public StageStateMachine stateMachine() {
        return stateMachine;
    }

    public List<String> taskIds() {
        return List.copyOf(taskIds);
    }

    public StageRetryPolicy retryPolicy() {
        return retryPolicy;
    }

    public int retryCount() {
        return retryCount.get();
    }

    public QueryFailure lastError() {
        return lastError;
    }

    /**
     * Binds the external shuffle allocation for the current stage generation.
     * A newer generation replaces the failed generation's allocation; stale
     * generations and allocation changes within one generation are rejected.
     */
    public void bindShuffleAllocation(ShuffleHandle handle, long planEpoch) {
        lifecycleLock.lock();
        try {
            checkNotNull(handle, "handle must not be null");
            if (planEpoch <= 0) {
                throw new IllegalArgumentException("shuffle planEpoch must be positive");
            }
            if (shufflePlanEpoch > planEpoch) {
                throw new IllegalStateException("stale shuffle allocation generation");
            }
            if (shufflePlanEpoch == planEpoch && shuffleHandle != null
                    && !shuffleHandle.shuffleId().equals(handle.shuffleId())) {
                throw new IllegalStateException(
                        "shuffle allocation changed within one stage generation");
            }
            if (shufflePlanEpoch < planEpoch) {
                shuffleExecutionOwner = null;
                shuffleReceipt = null;
            }
            shuffleHandle = handle;
            shufflePlanEpoch = planEpoch;
        } finally {
            lifecycleLock.unlock();
        }
    }

    /** Captures the allocation and epoch under the same lock used to replace them. */
    public ShufflePublication shufflePublication(String queryId) {
        lifecycleLock.lock();
        try {
            if (shuffleHandle == null) throw new IllegalStateException("Stage has no registered shuffle allocation");
            return new ShufflePublication(queryId, stageId(), shufflePlanEpoch, shuffleHandle.shuffleId());
        } finally {
            lifecycleLock.unlock();
        }
    }

    /** Binds verified publication evidence before dispatch admits downstream readers. */
    public void bindShuffleReceipt(ShufflePublication requested, ShuffleCommitReceipt receipt) {
        lifecycleLock.lock();
        try {
            if (!receipt.publication().equals(requested) || requested.stageId() != stageId()
                    || requested.generation() != shufflePlanEpoch || shuffleHandle == null
                    || !requested.allocationId().equals(shuffleHandle.shuffleId())
                    || receipt.producerCount() != shuffleHandle.expectedProducerCount()
                    || !receipt.producerSetSha256().equals(java.util.HexFormat.of().formatHex(
                            shuffleHandle.expectedProducerSetChecksum()))) {
                throw new IllegalStateException(
                        "Shuffle receipt does not match registered allocation and producer set");
            }
            shuffleHandle.validatePartitionCoverage(receipt.partitions().size());
            if (shuffleReceipt != null && !shuffleReceipt.equals(receipt)) {
                throw new IllegalStateException("Conflicting shuffle publication for the same allocation");
            }
            shuffleReceipt = receipt;
        } finally {
            lifecycleLock.unlock();
        }
    }

    /** Direct outputs become available through issued tickets; a registered external output requires publication. */
    public boolean exchangeReadyForConsumers() {
        lifecycleLock.lock();
        try {
            return hasExchangeReadyForConsumers();
        } finally {
            lifecycleLock.unlock();
        }
    }

    private boolean hasExchangeReadyForConsumers() {
        return shuffleHandle == null || shuffleReceipt != null;
    }

    /** Captures owner, routing and publication from one generation even while another thread retries a stage. */
    public PublishedShuffle publishedShuffle() {
        lifecycleLock.lock();
        try {
            var receipt = requireShuffleReceipt();
            if (shuffleExecutionOwner == null) {
                throw new IllegalStateException("External shuffle allocation is missing producer identity: stage="
                        + stageId());
            }
            return new PublishedShuffle(shuffleHandle, shuffleExecutionOwner, receipt);
        } finally {
            lifecycleLock.unlock();
        }
    }

    public record PublishedShuffle(ShuffleHandle handle, org.pangrova.protocol.v2.ExecutionOwnerIdentity owner,
            ShuffleCommitReceipt receipt) {}

    public ShuffleCommitReceipt requireShuffleReceipt() {
        var receipt = shuffleReceipt;
        if (receipt == null) throw new IllegalStateException("Shuffle allocation has not been published");
        return receipt;
    }

    /** Returns the registered shuffle allocation, or null before scheduling. */
    public ShuffleHandle shuffleHandle() {
        return shuffleHandle;
    }

    /** Binds the immutable producer identity governing this stage's shuffle allocation. */
    public void bindShuffleExecutionIdentity(
            long planEpoch,
            org.pangrova.protocol.v2.ExecutionOwnerIdentity executionOwner) {
        lifecycleLock.lock();
        try {
            checkNotNull(executionOwner, "executionOwner must not be null");
            if (planEpoch <= 0 || executionOwner.getFencingToken() <= 0) {
                throw new IllegalArgumentException(
                        "shuffle execution identity must be fenced");
            }
            if (shufflePlanEpoch != planEpoch) {
                throw new IllegalStateException(
                        "task planEpoch does not own the stage shuffle allocation");
            }
            if (shuffleExecutionOwner != null
                    && !shuffleExecutionOwner.equals(executionOwner)) {
                throw new IllegalStateException(
                        "stage shuffle execution owner changed after binding");
            }
            shuffleExecutionOwner = executionOwner;
        } finally {
            lifecycleLock.unlock();
        }
    }

    /** Returns the physical-plan epoch owning the shuffle allocation. */
    public long shufflePlanEpoch() {
        return shufflePlanEpoch;
    }

    /** Returns the fenced owner of the shuffle allocation, or null before dispatch. */
    public org.pangrova.protocol.v2.ExecutionOwnerIdentity shuffleExecutionOwner() {
        return shuffleExecutionOwner;
    }

    public int stageId() {
        return plan.stageId();
    }

    private boolean allTasksReported() {
        if (taskIds.isEmpty()) {
            return false;
        }
        int reported = finishedTaskIds.size() + failedTaskIds.size();
        return reported >= taskIds.size();
    }
}
