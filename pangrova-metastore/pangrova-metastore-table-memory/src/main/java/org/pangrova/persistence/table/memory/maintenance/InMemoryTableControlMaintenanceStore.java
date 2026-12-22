package org.pangrova.persistence.table.memory.maintenance;

import org.pangrova.table.api.enums.MaintenanceRunDisposition;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.exception.TableControlException;
import org.pangrova.table.api.maintenance.MaintenanceRunTransition;
import org.pangrova.table.api.maintenance.TableControlMaintenanceStore;
import org.pangrova.table.api.maintenance.TableMaintenancePolicy;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.common.concurrency.ThreadSafe;

import java.time.Instant;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Set;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Process-local maintenance policy and history.
 *
 * <p>Policy decisions must agree across coordinators, so deployments that enable
 * maintenance use the JDBC store. This implementation serves tests and
 * metadata-less modes.</p>
 */
@ThreadSafe
public final class InMemoryTableControlMaintenanceStore implements TableControlMaintenanceStore {

    private final Map<UUID, TableMaintenancePolicy> policies = new ConcurrentHashMap<>();
    private final Map<UUID, TableMaintenanceRun> runs = new ConcurrentHashMap<>();

    @Override
    public Optional<TableMaintenancePolicy> findPolicy(UUID tableId) {
        return Optional.ofNullable(policies.get(tableId));
    }

    @Override
    public Map<UUID, TableMaintenancePolicy> findPolicies(Set<UUID> tableIds) {
        if (tableIds.isEmpty()) return Map.of();
        org.pangrova.table.api.ownership.TableControlStore.requirePageLimit(tableIds.size());
        Map<UUID, TableMaintenancePolicy> result = new HashMap<>();
        for (UUID id : tableIds) {
            var policy = policies.get(id);
            if (policy != null) result.put(id, policy);
        }
        return Map.copyOf(result);
    }

    @Override
    public void savePolicy(TableMaintenancePolicy policy) {
        policies.put(policy.tableId(), policy);
    }

    @Override
    public synchronized void createRun(TableMaintenanceRun run) {
        if (run.state() != MaintenanceRunState.RUNNING) {
            throw new IllegalArgumentException("A maintenance admission must be RUNNING");
        }
        if (run.isWorkerCompaction() && findPendingWorkerCompaction(run.tableId()).isPresent()) {
            throw TableControlException.staleWrite("Original Worker compaction must settle first: " + run.tableId());
        }
        if (runs.putIfAbsent(run.runId(), run) != null) {
            throw TableControlException.staleWrite("Maintenance run already exists: " + run.runId());
        }
    }

    @Override
    public MaintenanceRunTransition.Settlement applyTerminalTransition(MaintenanceRunTransition transition) {
        AtomicReference<MaintenanceRunDisposition> disposition = new AtomicReference<>();
        TableMaintenanceRun settled = runs.compute(transition.expected().runId(), (id, current) -> {
            if (transition.expected().equals(current)) {
                disposition.set(MaintenanceRunDisposition.APPLIED);
                return transition.terminal();
            }
            if (transition.matchesReplay(current)) {
                disposition.set(MaintenanceRunDisposition.REPLAYED);
                return current;
            }
            throw TableControlException.staleWrite("Maintenance run admission or terminal receipt differs: " + id);
        });
        return new MaintenanceRunTransition.Settlement(disposition.get(), settled);
    }

    @Override
    public Optional<TableMaintenanceRun> findRun(UUID runId) {
        return Optional.ofNullable(runs.get(runId));
    }

    @Override
    public Optional<TableMaintenanceRun> findPendingWorkerCompaction(UUID tableId) {
        return runs.values().stream().filter(run -> run.tableId().equals(tableId)
                        && run.state() == MaintenanceRunState.RUNNING && run.isWorkerCompaction())
                .min(Comparator.comparing(TableMaintenanceRun::startedAt).thenComparing(TableMaintenanceRun::runId));
    }

    @Override
    public Optional<TableMaintenanceRun> findLatestWorkerCompaction(UUID tableId, String tenant) {
        return runs.values().stream().filter(run -> run.tableId().equals(tableId) && run.isWorkerCompaction()
                        && tenant.equals(run.details().get("maintenance_tenant")))
                .max(Comparator.comparing(TableMaintenanceRun::startedAt).thenComparing(TableMaintenanceRun::runId));
    }

    @Override
    public Optional<TableMaintenanceRun> findLatestRun(UUID tableId, MaintenanceOperation operation) {
        return runs.values().stream().filter(run -> run.tableId().equals(tableId) && run.operation() == operation)
                .max(Comparator.comparing(TableMaintenanceRun::startedAt).thenComparing(TableMaintenanceRun::runId));
    }

    @Override
    public Map<MaintenanceOperation, Instant> latestTerminalAttempts(UUID tableId,
            Set<MaintenanceOperation> operations) {
        if (operations.isEmpty()) return Map.of();
        var completed = new EnumMap<MaintenanceOperation, Instant>(MaintenanceOperation.class);
        for (var run : runs.values()) {
            if (run.tableId().equals(tableId) && operations.contains(run.operation())
                    && run.state() != MaintenanceRunState.RUNNING) {
                completed.merge(run.operation(), run.finishedAt(),
                        (first, second) -> first.isAfter(second) ? first : second);
            }
        }
        return Map.copyOf(completed);
    }

    @Override
    public List<TableMaintenanceRun> listRuns(UUID tableId, int limit) {
        if (limit <= 0) {
            return List.of();
        }
        return runs.values().stream()
                .filter(run -> run.tableId().equals(tableId))
                .sorted(Comparator.comparing(TableMaintenanceRun::startedAt)
                        .thenComparing(TableMaintenanceRun::runId).reversed())
                .limit(limit)
                .toList();
    }
}
