package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.CompactionPageClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.TableMaintenanceClient;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunDisposition;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.exception.TableControlException;
import org.pangrova.table.api.maintenance.MaintenanceRunTransition;
import org.pangrova.table.api.maintenance.TableControlMaintenanceStore;
import org.pangrova.table.api.maintenance.TableMaintenancePolicy;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.WorkerCompactionStatus;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

/** Production policy, admission and terminal receipt owner. The server fences every mutation at commit. */
record MetaTableMaintenanceStore(CoordinatorMetaRuntime runtime) implements TableControlMaintenanceStore {
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private static final UUID NONE = new UUID(0, 0);

    @Override
    public Optional<TableMaintenancePolicy> findPolicy(UUID table) {
        return new Call().policy(table);
    }

    @Override
    public Map<UUID, TableMaintenancePolicy> findPolicies(Set<UUID> tables) {
        var result = new HashMap<UUID, TableMaintenancePolicy>();
        var call = new Call();
        for (var table : tables) call.policy(table).ifPresent(policy -> result.put(table, policy));
        return Map.copyOf(result);
    }

    @Override
    public void savePolicy(TableMaintenancePolicy policy) {
        new Call().commit(MaintenanceRecords.save(policy));
    }

    @Override
    public void createRun(TableMaintenanceRun run) {
        new Call().commit(MaintenanceRecords.create(run));
    }

    @Override
    public MaintenanceRunTransition.Settlement applyTerminalTransition(MaintenanceRunTransition transition) {
        var call = new Call();
        var row = call.run(transition.expected().runId()).orElseThrow();
        if (!row.admission().equals(transition.expected())) {
            throw new TableControlException("Original maintenance admission changed");
        }
        var current = row.value();
        if (transition.matchesReplay(current)) {
            return new MaintenanceRunTransition.Settlement(MaintenanceRunDisposition.REPLAYED, current);
        }
        if (current.state() != MaintenanceRunState.RUNNING) {
            throw new TableControlException("Conflicting maintenance terminal");
        }
        call.commit(MaintenanceRecords.finish(transition, OptionalLong.empty()));
        return new MaintenanceRunTransition.Settlement(MaintenanceRunDisposition.APPLIED, transition.terminal());
    }

    @Override
    public Optional<TableMaintenanceRun> findRun(UUID run) {
        return new Call().run(run).map(MaintenanceRecords.Run::value);
    }

    @Override
    public Optional<TableMaintenanceRun> findPendingWorkerCompaction(UUID table) {
        var call = new Call();
        return call.summary(table).flatMap(MaintenanceRecords.Summary::pending)
                .map(run -> call.required(table, run).value())
                .filter(run -> run.state() == MaintenanceRunState.RUNNING && run.isWorkerCompaction());
    }

    @Override
    public Optional<TableMaintenanceRun> recoverUnissuedWorkerCompaction(TableMaintenanceRun original) {
        if (!original.isWorkerCompaction() || original.state() != MaintenanceRunState.RUNNING) {
            throw new IllegalArgumentException("Expected original running compaction");
        }
        var call = new Call();
        var current = runtime.executionOwner(CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS)
                .read(original.runId().toString(), call.deadline);
        if (!current.hasObservation()) throw new TableControlException("Missing maintenance grant observation");
        var cut = current.getObservation();
        if (!cut.hasOwner() || cut.getOwner().getRetired() || cut.getOwner().getRecoveryDrainState() != 1) {
            return Optional.empty();
        }
        return recoverUnissued(original, MetaExecutionGrants.anchor(cut.getOwner().getAnchor()));
    }

    static boolean metadataOnly(TableMaintenanceRun observed) {
        String marker = observed.details().get("compaction_recovery");
        return "RETIRED_BEFORE_FIRST_PAGE".equals(marker) || "RETIRED_BEFORE_FIRST_WORKER".equals(marker);
    }

    /** The observed page is a hint only. Meta proves no window or object exists at the commit cut. */
    Optional<TableMaintenanceRun> recoverUnissued(TableMaintenanceRun observed, ExecutionAnchor claim) {
        var call = new Call();
        var process = runtime.currentProcessFence().getIdentity();
        if (!claim.ownerId().equals(process.getCoordinatorId())
                || !claim.ownerIncarnation().equals(process.getIncarnation())
                || !WorkerCompactionRecoveryRuntime.successor(claim, observed)) return Optional.empty();
        var saved = call.run(observed.runId()).orElseThrow();
        if (!saved.admission().equals(observed) && !saved.value().equals(observed)) {
            throw new TableControlException("Compaction recovery admission changed");
        }
        var original = saved.admission();
        var status = call.client.workerStatus(original.runId(), call.deadline, call.workflow)
                .map(bytes -> MaintenanceRecords.workerStatus(bytes, original.runId())).orElseThrow();
        var progress = status.observation().orElseThrow();
        if (!status.run().equals(saved.value())
                || progress.executionState() != org.pangrova.table.api.enums.ExecutionState.RECOVERY_ACTIVE
                || progress.originalLeaseLive().orElseThrow()) return Optional.empty();
        var first = progress.latestPage();
        if (first.filter(page -> page.ordinal() != 0 || page.issued() != 0 || page.settled() != 0
                || page.pageSettled()).isPresent()) return Optional.empty();
        String disposition = first.isPresent() ? "RETIRED_BEFORE_FIRST_WORKER" : "RETIRED_BEFORE_FIRST_PAGE";
        var terminal = saved.value();
        if (terminal.state() == MaintenanceRunState.RUNNING) {
            terminal = original.finished(MaintenanceRunState.FAILED, "",
                    Map.of("compaction_recovery", disposition), Instant.now());
        } else if (!metadataOnly(terminal) || !disposition.equals(terminal.details().get("compaction_recovery"))) {
            return Optional.empty();
        }
        var transition = new MaintenanceRunTransition(original, terminal);
        var action = MaintenanceRecords.finish(transition, OptionalLong.of(claim.fencingToken()));
        if (!call.client.recoverUnissued(call.actor(), action, call.deadline, call.workflow)) return Optional.empty();
        var confirmed = call.run(original.runId()).orElseThrow().value();
        if (!terminal.equals(confirmed)) throw new TableControlException("Mismatched maintenance closure");
        return Optional.of(confirmed);
    }

    @Override
    public Optional<TableMaintenanceRun> findLatestWorkerCompaction(UUID table, String tenant) {
        var call = new Call();
        return call.summary(table).flatMap(MaintenanceRecords.Summary::worker)
                .map(run -> call.required(table, run).value())
                .filter(run -> run.isWorkerCompaction() && tenant.equals(run.details().get("maintenance_tenant")));
    }

    @Override
    public Optional<WorkerCompactionStatus> findWorkerCompactionStatus(UUID table, String tenant, Optional<UUID> run) {
        var call = new Call();
        return run.or(() -> call.summary(table).flatMap(MaintenanceRecords.Summary::worker))
                .flatMap(id -> call.client.workerStatus(id, call.deadline, call.workflow)
                        .map(row -> MaintenanceRecords.workerStatus(row, id)))
                .filter(status -> status.run().tableId().equals(table)
                        && tenant.equals(status.run().details().get("maintenance_tenant")));
    }

    @Override
    public boolean hasWorkerCompactionPage(UUID table, String tenant, UUID runId) {
        return findRun(runId).filter(run -> run.isWorkerCompaction() && run.tableId().equals(table)
                && tenant.equals(run.details().get("maintenance_tenant"))).map(this::hasPage).orElse(false);
    }

    private boolean hasPage(TableMaintenanceRun run) {
        var call = new Call();
        var key = new CompactionPageClient.Key(run.tableId(), run.runId(),
                Long.parseLong(run.details().get("lease_epoch")), 0);
        return runtime.compactionPage().page(key, call.deadline, call.workflow).isPresent();
    }

    @Override
    public Optional<TableMaintenanceRun> findLatestRun(UUID table, MaintenanceOperation operation) {
        var call = new Call();
        return call.summary(table).map(summary -> summary.operations().get(operation))
                .map(id -> call.required(table, id).value());
    }

    @Override
    public Map<MaintenanceOperation, Instant> latestTerminalAttempts(UUID table, Set<MaintenanceOperation> ops) {
        var selected = new HashMap<MaintenanceOperation, Instant>();
        new Call().summary(table).ifPresent(summary -> summary.terminal().forEach((op, time) -> {
            if (ops.contains(op)) selected.put(op, time);
        }));
        return Map.copyOf(selected);
    }

    @Override
    public List<TableMaintenanceRun> listRuns(UUID table, int limit) {
        if (limit <= 0) throw new IllegalArgumentException("A positive maintenance history limit is required");
        var call = new Call();
        var cursor = call.summary(table).flatMap(MaintenanceRecords.Summary::last);
        var seen = new HashSet<UUID>();
        var rows = new ArrayList<TableMaintenanceRun>();
        while (cursor.isPresent() && rows.size() < limit) {
            var id = cursor.orElseThrow();
            if (!seen.add(id)) throw new IllegalStateException("Cyclic maintenance history");
            var row = call.required(table, id);
            rows.add(row.value());
            cursor = row.previous();
        }
        return List.copyOf(rows);
    }

    record Expired(List<UUID> runs, Optional<UUID> next) {}

    Expired expired(Optional<UUID> after, int limit) {
        var call = new Call();
        var page = call.client.expired(after, limit, call.deadline, call.workflow);
        if (page.size() < 16 || page.size() % 16 != 0 || page.size() > 16 * (limit + 1)) {
            throw new IllegalStateException("Invalid maintenance recovery page");
        }
        var buffer = page.asReadOnlyByteBuffer();
        var next = id(buffer);
        var result = new ArrayList<UUID>();
        var previous = after.orElse(NONE);
        while (buffer.hasRemaining()) {
            var run = id(buffer);
            if (compare(previous, run) >= 0) throw new IllegalStateException("Unordered maintenance recovery page");
            result.add(run);
            previous = run;
        }
        if (!NONE.equals(next) && (compare(after.orElse(NONE), next) >= 0 || compare(previous, next) > 0)) {
            throw new IllegalStateException("Invalid maintenance recovery cursor");
        }
        return new Expired(List.copyOf(result), Optional.of(next).filter(id -> !NONE.equals(id)));
    }

    private static UUID id(ByteBuffer input) {
        return new UUID(input.getLong(), input.getLong());
    }

    private static int compare(UUID left, UUID right) {
        int high = Long.compareUnsigned(left.getMostSignificantBits(), right.getMostSignificantBits());
        return high != 0 ? high : Long.compareUnsigned(left.getLeastSignificantBits(), right.getLeastSignificantBits());
    }

    private final class Call {
        private final Instant deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        private final MetaCallDeadline workflow = MetaCallDeadline.start(deadline, BUDGET);
        private final TableMaintenanceClient client = runtime.tableMaintenance();

        private org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment actor() {
            runtime.requireExistingExecutionLease(workflow);
            var actor = runtime.readCoordinatorEnrollment(deadline);
            if (!actor.getIdentity().equals(runtime.currentProcessFence().getIdentity())) {
                throw new IllegalStateException("Changed maintenance enrollment");
            }
            return actor;
        }

        private void commit(byte[] action) {
            client.commit(actor(), action, deadline, workflow);
        }

        private Optional<MaintenanceRecords.Run> run(UUID id) {
            return client.run(id, deadline, workflow).map(row -> MaintenanceRecords.run(row, id));
        }

        private Optional<MaintenanceRecords.Summary> summary(UUID table) {
            return client.summary(table, deadline, workflow).map(row -> MaintenanceRecords.summary(row, table));
        }

        private Optional<TableMaintenancePolicy> policy(UUID table) {
            return client.policy(table, deadline, workflow).map(row -> MaintenanceRecords.policy(row, table));
        }

        private MaintenanceRecords.Run required(UUID table, UUID run) {
            return run(run).filter(r -> table.equals(r.value().tableId())).orElseThrow(
                    () -> new IllegalStateException("Maintenance index points to a missing or foreign run"));
        }
    }
}
