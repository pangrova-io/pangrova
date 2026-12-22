package org.pangrova.coordinator.query.statement;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionStageReadBudget;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;

import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

class CompactionStageReadAdmissionTest {
    @Test
    void issuesToTheWorkerCoveringTheExactRetainedParentOnTopOfInputAndOutput() {
        var work = work();
        var read = new CompactionStageReadBudget(521);
        long total = work.attempt().group().inputBytes() + work.attempt().plan().budget().maxOutputBytesPerGroup()
                + read.metadataBytes();
        var small = TestWorkerInfoBuilder.active("short-one-byte", "localhost", 8080, 8181);
        var exact = TestWorkerInfoBuilder.active("exact", "localhost", 8082, 8183);
        WorkerCompactionAdmissionSelector.QualifiedGrantPolicy policy = (worker, security, group) ->
                Optional.of(StageResourceGrant.newBuilder().setCpuSlots(1).setJvmHeapBytes(4096)
                        .setObjectStoreReadBytes(worker == small ? total - 1 : total)
                        .setObjectStoreWriteBytes(4096).build());
        var workers = new WorkerSelector() {
            @Override public WorkerInfo select(String tenant) { return small; }
            @Override public WorkerInfo selectMatching(String tenant, Predicate<WorkerInfo> requirement) {
                assertThat(requirement.test(small)).isFalse();
                assertThat(requirement.test(exact)).isTrue();
                return exact;
            }
            @Override public StageResourceGrant computeResourceLimit(int parallelism, int stages, WorkerInfo worker) {
                throw new AssertionError("Only the original granted budget may be used");
            }
        };
        var checked = new AtomicInteger();
        var transport = new TaskDispatcher() {
            @Override public boolean qualifyCompactionStage(SubmitTaskRequest request, WorkerInfo worker) {
                assertThat(worker).isEqualTo(exact);
                assertThat(request.taskRequest().getResourceGrant().getObjectStoreReadBytes()).isEqualTo(total);
                checked.incrementAndGet();
                return true;
            }
            @Override public DispatchResult dispatch(SubmitTaskRequest request, WorkerInfo worker) {
                throw new AssertionError("Selection does not execute the stage");
            }
        };
        var now = Instant.now();
        var deadline = now.plusSeconds(600);
        var owner = new ExecutionAnchor(work.attempt().plan().run().runId().toString(), "leader",
                "incarnation", 1, now, deadline);
        var security = SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor").build();
        var scheduler = new WorkerCompactionAdmissionSelector(workers, transport, policy, owner, security,
                deadline, () -> 1L, Clock.systemUTC(), Optional.of(read));
        assertThat(scheduler.select(work)).isPresent();
        assertThat(checked.get()).isOne();
        assertThat(new CompactionStageReadBudget(Long.MAX_VALUE).coveredBy(work.attempt(), Long.MAX_VALUE)).isFalse();
    }

    private static CompactionStageCodec.Work work() {
        var source = new TableVersionToken("iceberg", "1");
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, source.token());
        var plan = new CompactionPlan(run, new TableIdentity("iceberg", "physical", "/tmp/table", "schema"),
                source, "a".repeat(64), new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096));
        var group = new CompactionPlan.Group(0, new CompactionPlan.Scope("b".repeat(64), "c".repeat(64),
                OptionalInt.of(0)), "d".repeat(64), "inventory", 1, 10, 4096);
        return new CompactionStageCodec.Work(CatalogExecutionBinding.newBuilder()
                .setCatalogName("catalog").setConnectorProvider("iceberg")
                .setCatalogIncarnationId(UUID.randomUUID().toString()).setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[] {1})).build(), "schema", "table", 0,
                new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
    }
}
