package org.pangrova.coordinator.query.execution.dispatch.dag;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.google.protobuf.InvalidProtocolBufferException;

import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.query.api.session.QuerySession;

/**
 * Plans each ordinary retained Lance scan's exact Native object receipts
 * against its final bound stage plan before any task is issued. Multi-source
 * stages use the same per-source projection authority as the Worker.
 */
final class NativePartitionReadPlanner {
    private final CatalogRegistry registry;
    private final NativeReadReceiptPorts ports;

    NativePartitionReadPlanner(CatalogRegistry registry, NativeReadReceiptPorts ports) {
        this.registry = registry;
        this.ports = ports;
    }

    List<QuerySplit> plan(QuerySession session, BoundExecutionPlan boundPlan, List<QuerySplit> splits) {
        if (session == null || boundPlan == null || splits.isEmpty()
                || splits.stream().noneMatch(split -> eligible(split.data()))) {
            return splits;
        }
        boolean retainedDataset = session.snapshotReadFence().isPresent();
        if (registry == null || ports == null || !boundPlan.operatorBindings().isEmpty()) {
            if (retainedDataset) {
                throw new IllegalStateException("Retained Dataset requires its ordinary Native receipt planner");
            }
            return splits;
        }
        var projected = projection(boundPlan, splits, retainedDataset);
        if (projected.isEmpty()) return splits;
        var resolved = authorities(splits, retainedDataset);
        if (resolved.isEmpty()) return splits;
        var projection = projected.orElseThrow();
        var authorities = resolved.orElseThrow();
        var planned = new ArrayList<QuerySplit>(splits.size());
        for (QuerySplit split : splits) {
            DataSplit data = split.data();
            if (!eligible(data)) {
                planned.add(split);
                continue;
            }
            String[] source = data.getSourceId().split("\\.", 3);
            if (source.length != 3) {
                throw new IllegalArgumentException("Retained read split lacks its qualified source");
            }
            var port = authorities.get(data.getCatalog().getCatalogName());
            var connectorSession = SessionContextConverter.toConnectorSession(session, source[0], source[1]);
            planned.add(new QuerySplit(port.planReadSplit(connectorSession, data, projection),
                    split.filePaths(), split.estimatedPlacementWeight()));
        }
        return List.copyOf(planned);
    }

    private static Optional<NativeDatasetReadPlanCodec.PhysicalProjection> projection(
            BoundExecutionPlan plan, List<QuerySplit> splits, boolean retainedDataset) {
        try {
            var projection = NativeDatasetReadPlanCodec.physicalProjection(SubstraitPlanCodec.parse(plan.planBytes()));
            // Resolve every applicable source projection before the first receipt RPC.
            for (var split : splits) {
                if (eligible(split.data())) projection.requireSplit(split.data());
            }
            return Optional.of(projection);
        } catch (IllegalArgumentException | InvalidProtocolBufferException notAnOrdinaryRead) {
            if (retainedDataset) {
                throw new IllegalStateException("Retained Dataset lacks its exact Native stage projection",
                        notAnOrdinaryRead);
            }
            return Optional.empty();
        }
    }

    private Optional<Map<String, NativeDatasetReadReceiptPort>> authorities(
            List<QuerySplit> splits, boolean retainedDataset) {
        var authorities = new HashMap<String, NativeDatasetReadReceiptPort>();
        for (var split : splits) {
            DataSplit data = split.data();
            if (!eligible(data)) continue;
            String catalogName = data.getCatalog().getCatalogName();
            if (authorities.containsKey(catalogName)) continue;
            var authority = ports.forCatalog(registry.getCatalog(catalogName).getDescriptor());
            if (authority.isEmpty()) {
                // Other ordinary queries keep their previous path. An exact retained Dataset
                // candidate is not interchangeable with a path-only Native scan.
                if (retainedDataset) {
                    throw new IllegalStateException("Retained Dataset lacks its original Native receipt authority");
                }
                return Optional.empty();
            }
            authorities.put(catalogName, authority.orElseThrow());
        }
        return Optional.of(Map.copyOf(authorities));
    }

    /** Mirrors the retained read admission predicate; ineligible splits keep their current shape. */
    static boolean eligible(DataSplit data) {
        if (!"lance".equals(data.getConnectorId()) || !data.hasCatalog() || !data.hasFileDetail()
                || data.getPartitionValuesCount() != 0) {
            return false;
        }
        var detail = data.getFileDetail();
        if (detail.getFileFormat() != FileFormat.FILE_FORMAT_LANCE || !detail.hasScanPartition()
                || !detail.getScanPartition().hasAcceptedSnapshot()) {
            return false;
        }
        // Exact receipt planning needs the original revision scope; an ordinary local or
        // historical Lance snapshot carries none and must keep its existing split contract.
        if (detail.getScanPartition().getAcceptedSnapshot().getExactRevisionScopeSha256().isEmpty()) {
            return false;
        }
        return !detail.getScanPartition().hasExactReadReceipts()
                && !detail.hasSchemaEvolution() && !detail.hasSchemaDescriptorRef()
                && detail.getIndexEvalHintsCount() == 0 && detail.getRequiredSubfieldsCount() == 0;
    }
}
