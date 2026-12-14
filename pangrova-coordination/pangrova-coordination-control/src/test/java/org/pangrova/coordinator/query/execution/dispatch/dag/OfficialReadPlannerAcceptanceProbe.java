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
import org.pangrova.protocol.catalog.NativeOfficialIndexReadCodec;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.query.api.session.QuerySession;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Original private semantic ranked planner on an actual held query and actual registered Worker. */
public final class OfficialReadPlannerAcceptanceProbe {
    private OfficialReadPlannerAcceptanceProbe() {}

    public static DataSplit select(CatalogDescriptor descriptor, NativeDatasetReadReceiptPort control,
            WorkerInfo worker, QuerySession session, AcceptedSourceSnapshot snapshot, SnapshotPinOwner pin,
            Plan plan, List<DataSplit> original) {
        var ports = new NativeReadReceiptPorts();
        ports.bind(catalog -> Optional.of(control));
        var planner = new NativePartitionReadPlanner(catalog -> {
            if (!catalog.equals(descriptor.name())) throw new IllegalStateException("Different original catalog");
            return descriptor;
        }, ports);
        var target = new NativeDatasetReadReceiptPort.OfficialReadTarget(worker.workerId(),
                worker.workerExecutionIdentity().toProto(), worker.capabilityInventory());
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
        var declared = NativeOfficialIndexReadCodec.inspect(plan);
        ports.bindPrivateOfficialQualification((query, key, selected, intent) -> {
            assertThat(query.queryAuthority().orElseThrow()).isSameAs(session.queryAuthority().orElseThrow());
            assertThat(SourceRetentionIdentity.from(selected)).isEqualTo(SourceRetentionIdentity.from(snapshot));
            assertThat(intent).isEqualTo(declared);
            return Optional.of(new NativeReadReceiptPorts.OfficialQualification(query.queryAuthority().orElseThrow(),
                    SourceRetentionIdentity.from(snapshot), pin, target));
        });
        var bound = new BoundExecutionPlan(plan.toByteArray(), List.of());
        var scans = original.stream().map(split -> new QuerySplit(split, List.of(split.getOpaqueLocation()))).toList();
        var selected = planner.planOfficial(session, bound, scans, placement, true).orElseThrow();
        assertThat(selected.target()).isEqualTo(target);
        assertThat(selected.splits()).hasSize(1);
        return selected.splits().get(0).data();
    }
}
