package org.pangrova.worker.task.memory;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture;
import org.pangrova.worker.memory.NativeMemoryCoordinator;
import org.pangrova.worker.memory.NativeSpillController;
import org.pangrova.worker.resource.ResourceManager;
import org.pangrova.worker.resource.memory.CriticalPressureHandler;
import org.pangrova.worker.resource.memory.LargestQueryKiller;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.pangrova.worker.resource.memory.RootMemoryPool;
import org.pangrova.worker.resource.spill.SpillManager;
import org.pangrova.worker.resource.spill.SpillableBuffer;
import org.pangrova.worker.resource.thread.ThreadBudgetTracker;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises real Native growth callbacks and exact Java reservations against both Worker ledgers. */
class TaskMemoryRequestorFailureTest {

    @Test
    void issuedWriterReservesAndReleasesHeapSeparatelyFromNativeAndOutput() {
        var arbitrator = new MemoryArbitrator(256, 0);
        var node = new RootMemoryPool("root", 256).createNodePool("node", 256);
        var requestor = new TaskMemoryRequestor(arbitrator, node);
        var request = CanonicalTaskRequestTestFixture.builder(
                        "writer", "write-query", 1, 0, TaskKind.TASK_KIND_WRITE, new byte[0])
                .setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                        .setGrantId("writer:grant").setNativeMemoryBytes(80).setShuffleBufferBytes(32)
                        .setJvmHeapBytes(68).setCpuSlots(1))
                .build();
        var account = new TaskMemoryAccount("writer", SubmitTaskRequest.from(request));
        requestor.requestMemoryForTask(account);
        requestor.requestBufferMemory(account);
        assertThat(account.reservedJvmHeap()).isEqualTo(68);
        assertThat(account.requestedNativeMemoryBytes()).isEqualTo(80);
        assertThat(arbitrator.getUsedMemory()).isEqualTo(100);
        assertThat(node.getUsedBytes()).isEqualTo(100);
        requestor.releaseTaskMemory(account);
        requestor.releaseTaskMemory(account);
        assertThat(node.getUsedBytes()).isEqualTo(32);
        requestor.releaseBufferMemory(account);
        assertThat(node.getUsedBytes()).isZero();
        assertThat(arbitrator.getUsedMemory()).isZero();
        assertThat(node.getDoubleReleaseCount()).isZero();
    }

    @Test
    void spillFailureReleasesThePendingNativeAndNodeReservation() {
        var fixture = new AllocationFixture(new MemoryArbitrator(100, 0));
        var cause = new IOException("spill volume unavailable");
        var failure = new UncheckedIOException("spill failed", cause);
        fixture.failDuringSpill(() -> {
            fixture.assertPendingNativeReservation();
            throw failure;
        });

        assertThatThrownBy(() -> fixture.nativeMemory.reserve(44))
                .isSameAs(failure)
                .hasCause(cause)
                .hasNoSuppressedExceptions();

        fixture.assertRolledBack();
    }

    @Test
    void criticalKillFailureReleasesThePendingNativeAndNodeReservation() {
        var fixture = new AllocationFixture(new MemoryArbitrator(100, 0));
        var victimNode = new RootMemoryPool("victim-root", 32).createNodePool("victim-node", 32);
        var victim = victimNode.createQueryPool("victim", 16);
        assertThat(victim.tryReserve(8)).isEqualTo(8);
        var cause = new IllegalStateException("query cancellation failed");
        var failure = new IllegalStateException("critical pressure callback failed", cause);
        var handler = new CriticalPressureHandler(
                new LargestQueryKiller(), victimNode::getActiveQueryPools, pool -> {
                    assertThat(pool).isSameAs(victim);
                    fixture.assertPendingNativeReservation();
                    throw failure;
                });
        fixture.configure(new SpillManager(), handler);

        assertThatThrownBy(() -> fixture.nativeMemory.reserve(44))
                .isSameAs(failure)
                .hasCause(cause)
                .hasNoSuppressedExceptions();

        fixture.assertRolledBack();
        assertThat(victim.getUsedBytes()).isEqualTo(8);
    }

    @Test
    void spillErrorReleasesThePendingNativeAndNodeReservation() {
        var fixture = new AllocationFixture(new MemoryArbitrator(100, 0));
        var failure = new AssertionError("spill owner failed");
        fixture.failDuringSpill(() -> {
            fixture.assertPendingNativeReservation();
            throw failure;
        });

        assertThatThrownBy(() -> fixture.nativeMemory.reserve(44))
                .isSameAs(failure)
                .hasNoSuppressedExceptions();

        fixture.assertRolledBack();
    }

    @Test
    void rollbackFailureIsSuppressedWithoutSkippingNodeRelease() {
        var cleanupFailure = new IllegalStateException("release acknowledgement failed");
        var fixture = new AllocationFixture(new FailingReleaseArbitrator(cleanupFailure));
        fixture.configure(new SpillManager(), null);
        assertThatThrownBy(() -> fixture.requestor.requestBufferMemory(fixture.account))
                .hasMessageContaining("complete buffer grant")
                .satisfies(failure -> assertThat(failure.getSuppressed()).containsExactly(cleanupFailure));

        fixture.assertRolledBack();
    }

    @Test
    void bufferCleanupReleasesTheNodeCreditExactlyOnceAfterReleaseReportingFails() {
        var failure = new IllegalStateException("release acknowledgement failed");
        var fixture = new AllocationFixture(new FailingReleaseArbitrator(256, failure));
        fixture.configure(new SpillManager(), null);
        fixture.requestor.requestBufferMemory(fixture.account);
        assertThat(fixture.account.allocatedBufferMemory()).isEqualTo(80);
        assertThat(fixture.node.getUsedBytes()).isEqualTo(136);
        assertThat(fixture.arbitrator.getUsedMemory()).isEqualTo(176);

        assertThatThrownBy(() -> fixture.requestor.releaseBufferMemory(fixture.account)).isSameAs(failure);
        fixture.requestor.releaseBufferMemory(fixture.account);
        assertThat(fixture.account.allocatedBufferMemory()).isZero();
        assertThat(fixture.arbitrator.getUsedMemory()).isEqualTo(96);
        assertThat(fixture.node.getUsedBytes()).isEqualTo(56);
        assertThat(fixture.node.getDoubleReleaseCount()).isZero();
    }

    private static final class AllocationFixture {
        private final MemoryArbitrator arbitrator;
        private final RootMemoryPool root = new RootMemoryPool("root", 256);
        private final NodeMemoryPool node = root.createNodePool("node", 256);
        private final TaskMemoryAccount account;
        private final TaskMemoryRequestor requestor;
        private NativeMemoryCoordinator nativeMemory;

        private AllocationFixture(MemoryArbitrator arbitrator) {
            this.arbitrator = arbitrator;
            // Preserve both an unrelated query and a sibling task in this query.
            assertThat(arbitrator.requestMemory("other-query", 48)).isEqualTo(48);
            assertThat(arbitrator.requestMemory("request-query", 8)).isEqualTo(8);
            assertThat(node.tryReserve(16)).isEqualTo(16);
            var request = CanonicalTaskRequestTestFixture.builder(
                            "failing-task", "request-query", 1, 0,
                            TaskKind.TASK_KIND_READ, new byte[0])
                    .setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                            .setGrantId("failing-task:grant").setNativeMemoryBytes(80).setShuffleBufferBytes(80).setCpuSlots(1))
                    .build();
            account = new TaskMemoryAccount("failing-task", SubmitTaskRequest.from(request));
            requestor = new TaskMemoryRequestor(arbitrator, node);
        }

        private void configure(SpillManager spillManager, CriticalPressureHandler handler) {
            var resources = new ResourceManager(arbitrator, new ThreadBudgetTracker(1, 0, 0), spillManager, handler);
            nativeMemory = new NativeMemoryCoordinator(256, arbitrator, node,
                    new NativeSpillController(resources::handleMemoryPressure));
            assertThat(nativeMemory.reserve(40)).isEqualTo(40);
        }

        private void failDuringSpill(Runnable action) {
            var spillManager = new SpillManager();
            spillManager.registerCandidate(new FailingSpillBuffer(action).toSpillCandidate());
            configure(spillManager, null);
        }

        private void assertPendingNativeReservation() {
            assertThat(arbitrator.getUsedMemory()).isEqualTo(96);
            assertThat(arbitrator.queryAllocationsSnapshot())
                    .containsExactlyInAnyOrderEntriesOf(Map.of("other-query", 48L, "request-query", 8L));
            assertThat(node.getUsedBytes()).isEqualTo(100);
            assertThat(account.reservedJvmHeap()).isZero();
            assertThat(account.allocatedBufferMemory()).isZero();
        }

        private void assertRolledBack() {
            assertBudgetsAtBaseline();
            // Subsequent lifecycle cleanup must not release a sibling task's existing credit.
            requestor.releaseTaskMemory(account);
            requestor.releaseBufferMemory(account);
            assertBudgetsAtBaseline();
        }

        private void assertBudgetsAtBaseline() {
            assertThat(node.getUsedBytes()).isEqualTo(56);
            assertThat(nativeMemory.currentReservation()).isEqualTo(40);
            assertThat(nativeMemory.availableForNative()).isEqualTo(216);
            assertThat(node.getFreeBytes()).isEqualTo(200);
            assertThat(node.getDoubleReleaseCount()).isZero();
            assertThat(arbitrator.getUsedMemory()).isEqualTo(96);
            assertThat(arbitrator.getAvailableMemory()).isEqualTo(4);
            assertThat(arbitrator.queryAllocationsSnapshot())
                    .containsExactlyInAnyOrderEntriesOf(Map.of("other-query", 48L, "request-query", 8L));
            assertThat(root.getUsedBytes()).isEqualTo(256);
            assertThat(account.reservedJvmHeap()).isZero();
            assertThat(account.allocatedBufferMemory()).isZero();
        }
    }

    private static final class FailingSpillBuffer implements SpillableBuffer {
        private final Runnable action;

        private FailingSpillBuffer(Runnable action) {
            this.action = action;
        }

        @Override
        public String spillId() { return "failing-spill-owner"; }

        @Override
        public int spillPriority() { return 1; }

        @Override
        public long reclaimableBytes() { return 40; }

        @Override
        public long spillToDisk(long targetBytes) {
            assertThat(targetBytes).isEqualTo(40);
            action.run();
            throw new AssertionError("The failure callback must throw");
        }
    }

    /** Real accounting, followed by an injected release-reporting failure. */
    private static final class FailingReleaseArbitrator extends MemoryArbitrator {
        private final RuntimeException failure;

        private FailingReleaseArbitrator(RuntimeException failure) {
            this(100, failure);
        }

        private FailingReleaseArbitrator(long budget, RuntimeException failure) {
            super(budget, 0);
            this.failure = failure;
        }

        @Override
        public void release(String queryId, long bytes) {
            super.release(queryId, bytes);
            throw failure;
        }
    }
}
