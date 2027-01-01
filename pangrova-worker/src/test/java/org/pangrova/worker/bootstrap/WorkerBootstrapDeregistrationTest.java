package org.pangrova.worker.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;
import org.pangrova.worker.bootstrap.phase.WorkerHeartbeatBootstrap;
import org.pangrova.worker.bootstrap.phase.WorkerTelemetryInitializer;
import org.pangrova.worker.task.TaskManager;

import java.nio.channels.Pipe;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Meta owns retirement until both the local drain and its exact withdrawal are confirmed. */
class WorkerBootstrapDeregistrationTest {
    private final WorkerBootstrapConfig config = WorkerBootstrapConfig.withDefaults("meta-withdrawal");
    private final WorkerComponentRefs refs = new WorkerComponentRefs();
    private final TestWorkerBootstrap.Membership membership = new TestWorkerBootstrap.Membership();

    @Test
    void startupRollbackDeregistersAcknowledgedRegistrationBeforeClosingDependencies() {
        try (var tasks = TaskManager.forHttpWiringOnly()) {
            refs.setMetaMembership(membership);
            refs.setTaskManager(tasks);
            refs.setNativeCapabilityInventory(org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec
                    .encode(org.pangrova.testing.testkit.function.ActualNativeCatalogue.inventory()));
            WorkerHeartbeatBootstrap.register(config, refs);
            assertThat(membership.request().workerExecutionIdentity()).isEqualTo(tasks.workerExecutionIdentity());
            refs.retainNativeFunctionResource(() -> membership.events.add("functionsClosed"));
            cleanup();
            assertThat(membership.events).containsExactly(
                    "register", "beginDrain", "unregisterAfterDrain", "close", "functionsClosed");
            assertThat(refs.metaMembership()).isNull();
        }
    }

    @Test
    void failedOwnerCleanupKeepsRegistrationUntilRetryClosesOwner() throws Exception {
        var blocked = new AtomicBoolean(true);
        var pipe = Pipe.open();
        try (var source = pipe.source(); var sink = pipe.sink()) {
            refs.setMetaMembership(membership);
            refs.setCdcConsumer(() -> {
                if (blocked.get()) throw new java.io.IOException("Actual owner still retained");
                source.close();
                membership.events.add("sourceClosed");
            });
            assertThatThrownBy(this::cleanup).hasMessageContaining("CDC consumer");
            assertThat(membership.events).containsExactly("beginDrain");
            assertThat(refs.metaMembership()).isSameAs(membership);
            assertThat(source.isOpen()).isTrue();

            blocked.set(false);
            cleanup();
            assertThat(source.isOpen()).isFalse();
            assertThat(membership.events).containsExactly(
                    "beginDrain", "sourceClosed", "beginDrain", "unregisterAfterDrain", "close");
            assertThat(refs.metaMembership()).isNull();
        }
    }

    @Test
    void unresolvedWithdrawalRetainsDependentOwnersUntilConfirmed() throws Exception {
        var pipe = Pipe.open();
        try (var source = pipe.source(); var sink = pipe.sink()) {
            refs.setMetaMembership(membership);
            membership.retirementPending = true;
            refs.retainNativeFunctionResource(source);
            assertThatThrownBy(this::cleanup).isSameAs(membership.drainFailure);
            assertThat(refs.metaMembership()).isSameAs(membership);
            assertThat(source.isOpen()).isTrue();
            membership.retirementPending = false;
            cleanup();
            assertThat(membership.events).containsExactly(
                    "beginDrain", "unregisterAfterDrain", "beginDrain", "unregisterAfterDrain", "close");
            assertThat(source.isOpen()).isFalse();
            assertThat(refs.metaMembership()).isNull();
        }
    }

    private void cleanup() {
        new WorkerBootstrapCleanup(refs).close(config, new WorkerTelemetryInitializer());
    }
}
