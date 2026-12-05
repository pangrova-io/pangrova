package org.pangrova.coordinator.query.execution.dispatch.dag;

import java.util.ArrayList;
import java.util.List;

import com.google.protobuf.InvalidProtocolBufferException;

import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.query.api.session.QuerySession;

/**
 * Plans the exact Native object receipts of one ordinary retained Lance read
 * stage, after its final bound plan exists and before any task is issued.
 * Stages that are not an ordinary single-source read are returned unchanged.
 */
final class NativePartitionReadPlanner {
    private final CatalogRegistry registry;
    private final NativeReadReceiptPorts ports;

    NativePartitionReadPlanner(CatalogRegistry registry, NativeReadReceiptPorts ports) {
        this.registry = registry;
        this.ports = ports;
    }

    List<QuerySplit> plan(QuerySession session, BoundExecutionPlan boundPlan, List<QuerySplit> splits) {
        if (registry == null || ports == null || session == null || boundPlan == null
                || !boundPlan.operatorBindings().isEmpty() || splits.isEmpty()
                || splits.stream().noneMatch(split -> eligible(split.data()))) {
            return splits;
        }
        NativeDatasetReadPlanCodec.PhysicalProjection projection;
        try {
            projection = NativeDatasetReadPlanCodec.physicalProjection(
                    SubstraitPlanCodec.parse(boundPlan.planBytes()));
        } catch (IllegalArgumentException | InvalidProtocolBufferException notAnOrdinaryRead) {
            return splits;
        }
        var planned = new ArrayList<QuerySplit>(splits.size());
        var authorities = new java.util.HashMap<String, org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort>();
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
            String catalogName = data.getCatalog().getCatalogName();
            var port = authorities.computeIfAbsent(catalogName, name -> ports
                    .forCatalog(registry.getCatalog(name).getDescriptor())
                    .orElseThrow(() -> new IllegalStateException(
                            "Native read receipt authority is unavailable")));
            var connectorSession = SessionContextConverter.toConnectorSession(session, source[0], source[1]);
            planned.add(new QuerySplit(port.planReadSplit(connectorSession, data, projection),
                    split.filePaths(), split.estimatedPlacementWeight()));
        }
        return List.copyOf(planned);
    }

    /** Mirrors the retained read admission predicate; ineligible splits keep their current shape. */
    private static boolean eligible(DataSplit data) {
        if (!"lance".equals(data.getConnectorId()) || !data.hasCatalog() || !data.hasFileDetail()
                || data.getPartitionValuesCount() != 0) {
            return false;
        }
        var detail = data.getFileDetail();
        return detail.getFileFormat() == FileFormat.FILE_FORMAT_LANCE
                && detail.hasScanPartition() && detail.getScanPartition().hasAcceptedSnapshot()
                && !detail.getScanPartition().hasExactReadReceipts()
                && !detail.hasSchemaEvolution() && !detail.hasSchemaDescriptorRef()
                && detail.getIndexEvalHintsCount() == 0 && detail.getRequiredSubfieldsCount() == 0;
    }
}
