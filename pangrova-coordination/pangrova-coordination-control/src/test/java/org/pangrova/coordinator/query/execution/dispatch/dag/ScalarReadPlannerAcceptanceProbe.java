package org.pangrova.coordinator.query.execution.dispatch.dag;

import io.substrait.proto.Plan;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.query.api.session.QuerySession;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Test-jar entry to the original optional whole-root planner with its already acquired durable owner. */
public final class ScalarReadPlannerAcceptanceProbe {
    private ScalarReadPlannerAcceptanceProbe() {}

    public static DataSplit select(CatalogDescriptor descriptor, NativeDatasetReadReceiptPort control,
            WorkerInfo worker, QuerySession session, AcceptedSourceSnapshot snapshot, SnapshotPinOwner pin,
            int fieldId, Plan plan, List<QuerySplit> original, NativeScalarIndexReadProfile profile) {
        var ports = new NativeReadReceiptPorts();
        ports.bind(catalog -> Optional.of(control));
        var planner = new NativePartitionReadPlanner(catalog -> {
            if (!catalog.equals(descriptor.name())) throw new IllegalStateException("Different original catalog");
            return descriptor;
        }, ports);
        var target = new NativeDatasetReadReceiptPort.ScalarReadTarget(worker.workerId(),
                worker.workerExecutionIdentity().toProto(), worker.capabilityInventory(), profile);
        var placement = new WorkerSelector() {
            @Override public WorkerInfo select(String tenant) {
                if (!tenant.equals(session.tenantId())) throw new IllegalStateException("Different original tenant");
                return worker;
            }

            @Override public StageResourceGrant computeResourceLimit(int parallelism, int concurrent,
                    WorkerInfo selected) {
                throw new IllegalStateException("Planning is not actual task admission");
            }
        };
        var bound = new BoundExecutionPlan(plan.toByteArray(), List.of());
        // The exact same original scan cannot select a scalar without the independently installed host.
        assertThat(planner.tryScalar(session, bound, original, placement)).isEmpty();
        ports.bindPrivateScalarQualification((query, key, selected, equality) -> {
            assertThat(query.queryAuthority().orElseThrow()).isSameAs(session.queryAuthority().orElseThrow());
            assertThat(SourceRetentionIdentity.from(selected)).isEqualTo(SourceRetentionIdentity.from(snapshot));
            return Optional.of(new NativeReadReceiptPorts.ScalarQualification(
                    query.queryAuthority().orElseThrow(), SourceRetentionIdentity.from(snapshot), pin,
                    fieldId, target));
        });
        var first = planner.tryScalar(session, bound, original, placement).orElseThrow();
        // A fresh stage selection is legal with the same actual still-held original query and Worker.
        // This executes the real Native metadata owner twice; it must have joined both bounded reads.
        var repeated = planner.tryScalar(session, bound, original, placement).orElseThrow();
        assertThat(first.target()).isEqualTo(target);
        assertThat(repeated.target()).isEqualTo(target);
        assertThat(first.splits()).hasSize(1).isEqualTo(repeated.splits());
        return first.splits().get(0).data();
    }
}
