package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunAdmission;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost.PublicationClaim;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.server.coordinator.bootstrap.enums.CompactionVisit;
import org.pangrova.table.api.enums.ExecutionState;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.WorkerCompactionStatus;
import org.pangrova.table.maintenance.TableControlMaintenanceService;

import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/** Reconciles original Worker runs. Only Meta can settle a run or retire its execution. */
final class WorkerCompactionRecoveryRuntime implements RecoveredTaskDrainPoll.CompactionRecovery {
    private static final int PAGE_SIZE = 8;
    private final HighAvailabilityCoordinationService coordination;
    private final TableControlMaintenanceService history;
    private final MetaTableMaintenanceStore store;
    private final String coordinator;
    private volatile boolean serving;
    private volatile MetaPaimonSealedRecovery sealedPaimon;
    private MetaCompactionStages stages;
    private TaskDispatcher transport;

    // Only the expiry reconciler reads these. No HTTP callback can retain an authority or write metadata.
    private record Pending(ExecutionAnchor claim, TableMaintenanceRun run, MetaCompactionStages.Drain original,
            CompletableFuture<SchedulerCancelResult> response) {}
    private final Map<String, Pending> drains = new HashMap<>();
    private final LinkedHashMap<UUID, Integer> positions = new LinkedHashMap<>();

    synchronized void installDrains(MetaCompactionStages stages, TaskDispatcher transport) {
        if (serving || this.stages != null) throw new IllegalStateException("Compaction drains already installed");
        this.stages = java.util.Objects.requireNonNull(stages);
        this.transport = java.util.Objects.requireNonNull(transport);
    }

    synchronized void installSealedPaimon(MetaPaimonSealedRecovery resolver) {
        if (serving || sealedPaimon != null) throw new IllegalStateException("Sealed Paimon recovery already installed");
        sealedPaimon = java.util.Objects.requireNonNull(resolver);
    }
    private final java.util.Set<String> publishing = java.util.concurrent.ConcurrentHashMap.newKeySet();
    // Confined to the single expiry reconciler. Resolve a failed yield before
    // acquiring another execution, without repeating any settlement operation.
    private ExecutionAnchor pendingYield;
    private Optional<UUID> after = Optional.empty();

    WorkerCompactionRecoveryRuntime(HighAvailabilityCoordinationService coordination,
            TableControlMaintenanceService history, MetaTableMaintenanceStore store, String coordinator) {
        this.coordination = coordination;
        this.history = history;
        this.store = store;
        this.coordinator = coordinator;
    }

    /** A new authorized request may reopen the original run even after the drain poll yielded it. */
    synchronized PublicationClaim publication(TableMaintenanceRun admission) {
        String execution = admission.runId().toString();
        if (!serving || !publishing.add(execution)) {
            throw new IllegalStateException("Compaction publication is unavailable or already active");
        }
        boolean opened = false;
        try {
            var pending = history.findWorkerCompactionExecution(execution).orElseThrow();
            if (!pending.equals(admission) || pending.state() != MaintenanceRunState.RUNNING
                    || !coordination.acquireQueryOwnership(execution, coordinator)) {
                throw new IllegalStateException("Original compaction is no longer pending or locally owned");
            }
            var claim = coordination.requireExecutionAnchor(execution);
            opened = true;
            return new PublicationClaim(claim, () -> finishPublication(claim, admission));
        } finally {
            if (!opened) publishing.remove(execution);
        }
    }

    private synchronized void finishPublication(ExecutionAnchor claim, TableMaintenanceRun run) {
        publishing.remove(claim.executionId());
        if (!successor(claim, run)) return;
        var result = visit(claim);
        if (result != CompactionVisit.RETIRED && result != CompactionVisit.DEFERRED) defer(claim);
    }

    void enable() { serving = true; }

    void seal() { serving = false; }

    boolean owns(ExecutionAnchor claim) {
        return history.findWorkerCompactionExecution(claim.executionId()).isPresent();
    }

    /** Called by the single expiry reconciler. Sparse pages still advance the cursor. */
    void poll() {
        if (!serving) return;
        if (pendingYield != null) {
            var current = coordination.currentDurableExecutionAnchor(pendingYield.executionId());
            if (current.isPresent() && sameGrant(current.orElseThrow(), pendingYield)) {
                defer(pendingYield);
            }
            pendingYield = null;
        }
        collectResponses();
        if (!serving) return;
        var page = store.expired(after, PAGE_SIZE);
        after = page.next();
        for (var id : page.runs()) {
            if (!serving) return;
            String execution = id.toString();
            if (publishing.contains(execution)) continue;
            var run = history.findWorkerCompactionExecution(execution).orElseThrow();
            if (!coordination.acquireQueryOwnership(execution, coordinator)) continue;
            var claim = coordination.requireExecutionAnchor(execution);
            // A renewal can win between discovery and acquire, returning the original owner.
            if (!successor(claim, run)) continue;
            pendingYield = claim;
            var result = startDrain(run, claim) ? CompactionVisit.DEFERRED : inspect(claim);
            if (result != CompactionVisit.RETIRED && result != CompactionVisit.DEFERRED) defer(claim);
            pendingYield = null;
        }
    }

    static Optional<WorkerCompactionStatus.Page> outstanding(TableMaintenanceRun run, WorkerCompactionStatus status) {
        if (!run.equals(status.run()) || run.state() != MaintenanceRunState.RUNNING) return Optional.empty();
        return status.observation().filter(progress -> progress.executionState() == ExecutionState.RECOVERY_ACTIVE
                        && progress.originalLeaseLive().equals(Optional.of(false)))
                .flatMap(WorkerCompactionStatus.Observation::latestPage)
                .filter(page -> !page.pageSettled() && page.drained() < page.issued());
    }

    private synchronized boolean reserveDrain(String execution) {
        return serving && publishing.add(execution);
    }

    private boolean startDrain(TableMaintenanceRun run, ExecutionAnchor claim) {
        if (stages == null || run.state() != MaintenanceRunState.RUNNING || drains.size() >= PAGE_SIZE) return false;
        String execution = claim.executionId();
        if (!reserveDrain(execution)) return true;
        try {
            var status = store.findWorkerCompactionStatus(run.tableId(), run.details().get("maintenance_tenant"),
                    Optional.of(run.runId())).orElseThrow();
            var page = outstanding(run, status);
            if (page.isEmpty()) {
                positions.remove(run.runId());
                return false;
            }
            var progress = page.orElseThrow();
            int groups = Math.toIntExact(progress.groups());
            int index = positions.getOrDefault(run.runId(), 0) % groups;
            // A missing or unissued slot must not starve an unrelated dispatched sibling.
            positions.put(run.runId(), (index + 1) % groups);
            if (positions.size() > CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS) {
                positions.remove(positions.keySet().iterator().next());
            }
            var selection = stages.pendingDrain(run, claim, progress, index);
            if (selection.isEmpty()) return false;
            var original = selection.orElseThrow();
            var live = current(claim).orElseThrow(() -> new IllegalStateException("Lost compaction recovery claim"));
            var response = transport.recoverTaskDrain(original.issued());
            drains.put(execution, new Pending(live, run, original, response));
            return true;
        } finally {
            if (!drains.containsKey(execution)) publishing.remove(execution);
        }
    }

    private Optional<ExecutionAnchor> current(ExecutionAnchor expected) {
        return coordination.currentDurableExecutionAnchor(expected.executionId())
                .filter(actual -> liveGrant(actual, expected, coordinator, serving, Instant.now()));
    }

    static boolean liveGrant(ExecutionAnchor actual, ExecutionAnchor expected, String coordinator,
            boolean serving, Instant now) {
        return serving && coordinator.equals(actual.ownerId()) && sameGrant(actual, expected)
                && actual.expiresAt().isAfter(now);
    }

    private void collectResponses() {
        var iterator = drains.entrySet().iterator();
        while (iterator.hasNext() && serving) {
            var pending = iterator.next().getValue();
            var claim = current(pending.claim());
            if (claim.isPresent() && !pending.response().isDone()) continue;
            iterator.remove();
            pendingYield = claim.orElse(null);
            try {
                if (claim.isEmpty()) continue;
                var result = pending.response().getNow(null);
                if (result == null || !result.isSuccess()) continue;
                var original = pending.original();
                var run = history.findWorkerCompactionExecution(pending.claim().executionId());
                if (!run.equals(Optional.of(pending.run()))) continue;
                var selected = current(claim.orElseThrow());
                if (selected.isPresent()) {
                    stages.recover(original, selected.orElseThrow(), result.executionDrainReceipt().toByteArray(),
                            () -> current(pending.claim()).isPresent());
                }
            } finally {
                publishing.remove(pending.claim().executionId());
                if (pendingYield != null && serving) defer(pendingYield);
                pendingYield = null;
            }
        }
    }

    @Override
    public CompactionVisit visit(ExecutionAnchor claim) {
        var result = inspect(claim);
        if (result == CompactionVisit.COLLECT_DRAINS && stages != null) {
            // The dedicated reconciler selects compaction windows. Never fall through to SQL issuances.
            defer(claim);
            return CompactionVisit.DEFERRED;
        }
        return result;
    }

    private CompactionVisit inspect(ExecutionAnchor claim) {
        var observed = history.findWorkerCompactionExecution(claim.executionId());
        if (observed.isEmpty()) return CompactionVisit.OTHER;
        if (!serving) return CompactionVisit.RETRY;
        if (publishing.contains(claim.executionId())) return CompactionVisit.DEFERRED;
        var original = observed.orElseThrow();
        if (!successor(claim, original)) return CompactionVisit.RETRY;
        boolean failedPaimon=original.state()==MaintenanceRunState.FAILED
                && "RETIRED_BEFORE_METADATA_SUBMISSION".equals(original.details().get("compaction_recovery"));
        if (original.state() == MaintenanceRunState.RUNNING || failedPaimon || MetaTableMaintenanceStore.metadataOnly(original)) {
            // A successor must obtain its own fenced confirmation, even after the
            // original metadata-only terminal was published by a previous successor.
            var closed = store.recoverUnissued(original, claim);
            if (closed.isEmpty()) {
                String tenant = original.details().get("maintenance_tenant");
                if ((!failedPaimon && original.state() != MaintenanceRunState.RUNNING)
                        || !history.hasWorkerCompactionPage(original.tableId(), tenant, original.runId())) {
                    return CompactionVisit.RETRY;
                }
                var resolver = sealedPaimon;
                if (resolver == null) return CompactionVisit.COLLECT_DRAINS;
                if (!publishing.add(claim.executionId())) return CompactionVisit.DEFERRED;
                try {
                    var disposition=resolver.finish(original, claim, () -> {
                        if (!serving || !claim.expiresAt().isAfter(java.time.Instant.now())
                                || !coordination.validateDurableExecutionToken(claim.executionId(), claim.fencingToken())) {
                            throw new IllegalStateException("Paimon recovery no longer owns its execution");
                        }
                    });
                    if (disposition==MetaPaimonSealedRecovery.Outcome.NONE) return CompactionVisit.COLLECT_DRAINS;
                    var terminal = history.findWorkerCompactionExecution(original.runId().toString()).orElseThrow();
                    var expected=disposition==MetaPaimonSealedRecovery.Outcome.PUBLISHED?MaintenanceRunState.SUCCEEDED:MaintenanceRunState.FAILED;
                    if (terminal.state() != expected || !successor(claim, terminal)
                            || expected==MaintenanceRunState.FAILED && (!terminal.versionAfter().isEmpty()
                                || !"RETIRED_BEFORE_METADATA_SUBMISSION".equals(terminal.details().get("compaction_recovery")))) {
                        throw new IllegalStateException("Sealed Paimon publication lacks its exact terminal run");
                    }
                } finally {
                    publishing.remove(claim.executionId());
                }
            } else {
                var result = closed.orElseThrow();
                if (!result.tableId().equals(original.tableId()) || !successor(claim, result)
                        || result.state() != MaintenanceRunState.FAILED) {
                    throw new IllegalStateException("Unexpected compaction retirement receipt");
                }
            }
        }
        // Retire compares the terminal run and all physical windows with this exact
        // successor in the execution transaction. No observation alone releases a slot.
        if (coordination.releaseDrainedRecoveryClaim(claim, false)
                || coordination.isQueryRetired(claim.executionId())) {
            return CompactionVisit.RETIRED;
        }
        return CompactionVisit.RETRY;
    }

    static boolean sameGrant(ExecutionAnchor current, ExecutionAnchor expected) {
        return current.executionId().equals(expected.executionId())
                && current.ownerId().equals(expected.ownerId())
                && current.ownerIncarnation().equals(expected.ownerIncarnation())
                && current.fencingToken() == expected.fencingToken();
    }

    static boolean successor(ExecutionAnchor claim, TableMaintenanceRun run) {
        return run.isWorkerCompaction() && run.runId().toString().equals(claim.executionId())
                && claim.fencingToken() > WorkerCompactionRunAdmission.reopen(run).executionFence();
    }

    @Override
    public synchronized void defer(ExecutionAnchor claim) {
        if (!publishing.contains(claim.executionId())) coordination.yieldExecution(claim);
    }
}
