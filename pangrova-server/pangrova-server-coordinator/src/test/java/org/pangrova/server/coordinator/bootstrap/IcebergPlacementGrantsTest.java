package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.coordinator.query.statement.WorkerCompactionAdmissionSelector;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.protocol.catalog.enums.IcebergCompactionGroupKind;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;

import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

class IcebergPlacementGrantsTest {
    private static final SecurityContext TENANT = SecurityContext.newBuilder()
            .setTenantId("tenant").setPrincipal("actor").build();
    private static final StageResourceGrant ORIGINAL = StageResourceGrant.newBuilder().setGrantId("original").setCpuSlots(2)
            .setJvmHeapBytes(4096).setSpillBytes(16384).setObjectStoreReadBytes(4096)
            .setObjectStoreWriteBytes(4096).build();

    @Test
    void resolvesOneGroupAcrossTheFleetAndReloadsTheExactCurrentGroupForTheWinningPeer() {
        var originalChecks = new AtomicInteger();
        var groupReads = new AtomicInteger();
        var winner = TestWorkerInfoBuilder.active("winner", "localhost", 8080, 8181);
        var peer = new IcebergCompactionQualification.Peer(winner.workerId(), winner.workerExecutionIdentity());
        var budget = new NativeSortBudget(1024, 8192, 2048, 8192, 2);
        var active = new AtomicReference<>(new IcebergPlacementGrants.Group(
                IcebergCompactionGroupKind.NATIVE_SORT, Map.of(peer, budget)));
        var policy = new IcebergPlacementGrants((worker, security, work) -> {
            originalChecks.incrementAndGet();
            return Optional.of(ORIGINAL);
        }, (security, work) -> {
            assertThat(security).isEqualTo(TENANT);
            groupReads.incrementAndGet();
            return active.get();
        });
        var work = work("iceberg");
        var candidates = policy.forPlacement(TENANT, work);
        for (int i = 0; i < 128; i++) {
            var worker = TestWorkerInfoBuilder.active("worker-" + i, "localhost", 8080, 8181);
            assertThat(candidates.apply(worker)).isEmpty();
        }
        assertThat(NativeSortBudget.original(candidates.apply(winner).orElseThrow())).isEqualTo(budget);
        assertThat(groupReads.get()).isEqualTo(1);
        assertThat(NativeSortBudget.original(policy.grant(winner, TENANT, work).orElseThrow())).isEqualTo(budget);
        // A new admission after withdrawing this exact peer may not reuse the successful placement's result.
        active.set(new IcebergPlacementGrants.Group(
                IcebergCompactionGroupKind.NATIVE_SORT, Map.of()));
        assertThat(policy.grant(winner, TENANT, work)).isEmpty();
        assertThat(groupReads.get()).isEqualTo(3);
        assertThat(originalChecks.get()).isEqualTo(131);
    }

    @Test
    void deleteAwareUsesOnlyTheExactProvisionedPeerAndTheOriginalResourceGrant() {
        var original = TestWorkerInfoBuilder.active("delete-aware", "localhost", 8080, 8181);
        var peer = new IcebergCompactionQualification.Peer(original.workerId(), original.workerExecutionIdentity());
        var group = new IcebergPlacementGrants.Group(
                IcebergCompactionGroupKind.DELETE_AWARE, Map.of(), java.util.Set.of(peer));
        var policy = new IcebergPlacementGrants((worker, security, work) -> Optional.of(ORIGINAL),
                (security, work) -> group);
        var work = work("iceberg");
        assertThat(policy.grant(original, TENANT, work)).contains(ORIGINAL);
        assertThat(policy.forPlacement(TENANT, work).apply(original)).contains(ORIGINAL);
        var ordinary = TestWorkerInfoBuilder.active("ordinary", "localhost", 8082, 8183);
        assertThat(policy.grant(ordinary, TENANT, work)).isEmpty();
    }

    @Test
    void unrelatedFormatAndEmptyOriginalAdmissionNeverOpenTheIcebergRole() {
        var groupReads = new AtomicInteger();
        var worker = TestWorkerInfoBuilder.active("registered", "localhost", 8080, 8181);
        var policy = new IcebergPlacementGrants((candidate, security, work) -> {
            if (work.catalog().getConnectorProvider().equals("iceberg")) return Optional.empty();
            return Optional.of(ORIGINAL);
        }, (security, work) -> {
            groupReads.incrementAndGet();
            return IcebergPlacementGrants.Group.unavailable();
        });
        var paimon = work("paimon");
        assertThat(policy.forPlacement(TENANT, paimon).apply(worker)).contains(ORIGINAL);
        assertThat(policy.grant(worker, TENANT, paimon)).contains(ORIGINAL);
        var iceberg = work("iceberg");
        assertThat(policy.forPlacement(TENANT, iceberg).apply(worker)).isEmpty();
        assertThat(policy.grant(worker, TENANT, iceberg)).isEmpty();
        assertThat(groupReads.get()).isZero();
    }

    @Test
    void actualAdmissionUsesOneClassificationForThePlacementAndAnotherForTheOriginalRequest() {
        var work = work("iceberg");
        var workers = List.of(TestWorkerInfoBuilder.active("one", "localhost", 8080, 8181),
                TestWorkerInfoBuilder.active("two", "localhost", 8082, 8183));
        var resolves = new AtomicInteger();
        var originalChecks = new AtomicInteger();
        var policy = new IcebergPlacementGrants((worker, security, group) -> {
            originalChecks.incrementAndGet();
            return Optional.of(ORIGINAL);
        }, (security, group) -> {
            resolves.incrementAndGet();
            return new IcebergPlacementGrants.Group(
                IcebergCompactionGroupKind.ORDINARY, Map.of());
        });
        var now = Instant.now();
        var deadline = now.plusSeconds(600);
        var owner = new ExecutionAnchor(work.attempt().plan().run().runId().toString(),
                "leader", "incarnation", 1, now, deadline);
        var checked = new AtomicInteger();
        var transport = new TaskDispatcher() {
            @Override public boolean qualifyCompactionStage(SubmitTaskRequest request, WorkerInfo worker) {
                var issued = request.taskRequest().getResourceGrant();
                assertThat(issued.getGrantId()).isEqualTo("compact-" + work.attempt().attemptId() + ":stage");
                assertThat(issued.toBuilder().setGrantId(ORIGINAL.getGrantId()).build()).isEqualTo(ORIGINAL);
                assertThat(request.taskRequest().getAttempt().getWorkerExecutionIdentity())
                        .isEqualTo(workers.get(1).workerExecutionIdentity().toProto());
                checked.incrementAndGet();
                return true;
            }
            @Override public DispatchResult dispatch(SubmitTaskRequest request, WorkerInfo worker) {
                throw new AssertionError("Placement does not issue a task");
            }
        };
        var selector = new WorkerCompactionAdmissionSelector(fleet(workers), transport, policy,
                owner, TENANT, deadline, () -> 1, Clock.systemUTC());
        assertThat(selector.select(work)).isPresent();
        assertThat(resolves.get()).isEqualTo(2);
        assertThat(originalChecks.get()).isEqualTo(3);
        assertThat(checked.get()).isEqualTo(1);
    }

    private static WorkerSelector fleet(List<WorkerInfo> workers) {
        return new WorkerSelector() {
            @Override public WorkerInfo select(String tenant) { return workers.get(0); }
            @Override public WorkerInfo selectMatching(String tenant, Predicate<WorkerInfo> requirement) {
                return workers.stream().filter(requirement).toList().get(1);
            }
            @Override public StageResourceGrant computeResourceLimit(int parallelism, int stages, WorkerInfo selected) {
                return ORIGINAL;
            }
        };
    }

    private static CompactionStageCodec.Work work(String provider) {
        var source = new TableVersionToken(provider, "1");
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, source.token());
        var plan = new CompactionPlan(run, new TableIdentity(provider, "physical", "/tmp/table", "schema"),
                source, "a".repeat(64), new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096));
        var group = new CompactionPlan.Group(0, new CompactionPlan.Scope("b".repeat(64), "c".repeat(64),
                OptionalInt.of(0)), "d".repeat(64), "inventory", 1, 10, 4096);
        return new CompactionStageCodec.Work(CatalogExecutionBinding.newBuilder()
                .setCatalogName("catalog").setConnectorProvider(provider)
                .setCatalogIncarnationId(UUID.randomUUID().toString()).setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[] {1})).build(), "schema", "table", 0,
                new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
    }
}
