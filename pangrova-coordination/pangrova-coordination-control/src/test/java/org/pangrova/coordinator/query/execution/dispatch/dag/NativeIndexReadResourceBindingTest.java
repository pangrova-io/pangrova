package org.pangrova.coordinator.query.execution.dispatch.dag;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorResourceRequirement;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

class NativeIndexReadResourceBindingTest {
    @Test
    void exactIndexPlanUsesOnlyItsConfiguredReadBudget() {
        var ports = new NativeReadReceiptPorts();
        var plan = plan(0, 0);
        assertThatIllegalStateException().isThrownBy(() -> ports.bindNativeIndexResources("tenant", plan));
        ports.bindPrivateNativeIndexRead(new NativeReadReceiptPorts.NativeIndexPlacement() {
            @Override
            public long admittedReadBytes(String tenant, OperatorBinding binding) {
                return tenant.equals("tenant") ? 1024 : 0;
            }

            @Override
            public boolean supports(String tenant, List<OperatorBinding> bindings, WorkerInfo worker) {
                return false; // No live registration in this fixture.
            }
        });
        var bound = ports.bindNativeIndexResources("tenant", plan);
        assertThat(bound.operatorBindings().get(0).getResources().getObjectStoreReadBytes()).isEqualTo(1024);
        assertThat(ports.supportsNativeIndexRead("tenant", bound.operatorBindings(), null)).isFalse();
        assertThatIllegalArgumentException().isThrownBy(() -> ports.bindNativeIndexResources("tenant", plan(1025, 0)));
        assertThatIllegalArgumentException().isThrownBy(() -> ports.bindNativeIndexResources("tenant", plan(0, 1)));
        assertThatIllegalArgumentException().isThrownBy(() -> ports.bindNativeIndexResources("other", plan));
        var ordinary = new BoundExecutionPlan(new byte[] {1}, List.of(), List.of());
        assertThat(ports.bindNativeIndexResources("tenant", ordinary)).isSameAs(ordinary);
    }

    private static BoundExecutionPlan plan(long read, long write) {
        var operator = OperatorBinding.newBuilder().setPlanNodeId("index").addArtifacts(ArtifactBinding.newBuilder()
                        .setOriginalIndexStorage(ArtifactStorageAuthority.getDefaultInstance()))
                .setResources(OperatorResourceRequirement.newBuilder().setObjectStoreReadBytes(read)
                        .setObjectStoreWriteBytes(write)).build();
        return new BoundExecutionPlan(new byte[] {1}, List.of(operator), List.of());
    }
}
