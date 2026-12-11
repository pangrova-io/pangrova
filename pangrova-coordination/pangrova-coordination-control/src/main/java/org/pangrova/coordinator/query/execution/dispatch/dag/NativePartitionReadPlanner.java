package org.pangrova.coordinator.query.execution.dispatch.dag;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.google.protobuf.InvalidProtocolBufferException;

import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.NativeScalarIndexReadCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;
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
    private final java.util.function.Function<String, org.pangrova.metadata.api.catalog.CatalogDescriptor> catalogs;
    private final NativeReadReceiptPorts ports;

    NativePartitionReadPlanner(CatalogRegistry registry, NativeReadReceiptPorts ports) {
        this(registry == null ? null : name -> registry.getCatalog(name).getDescriptor(), ports);
    }

    NativePartitionReadPlanner(
            java.util.function.Function<String, org.pangrova.metadata.api.catalog.CatalogDescriptor> catalogs,
            NativeReadReceiptPorts ports) {
        this.catalogs = catalogs;
        this.ports = ports;
    }

    record ScalarPlan(List<QuerySplit> splits, NativeDatasetReadReceiptPort.ScalarReadTarget target) {}

    private record ScalarSource(List<String> name, DataSplit first,
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef snapshot) {}

    /** Called only for the actual ordinary whole root stage, before any task issuance. */
    Optional<ScalarPlan> tryScalar(QuerySession session, BoundExecutionPlan boundPlan, List<QuerySplit> splits,
            WorkerSelector workers) {
        if (!scalarEligible(session, boundPlan, splits, workers)) return Optional.empty();
        var candidate = singleScalarSource(splits);
        if (candidate.isEmpty()) return Optional.empty();
        var source = candidate.orElseThrow();
        final io.substrait.proto.Plan original;
        try {
            original = SubstraitPlanCodec.parse(boundPlan.planBytes());
        } catch (InvalidProtocolBufferException unsupported) {
            return Optional.empty(); // The original plan path retains its own validation.
        }
        var equality = NativeScalarIndexReadCodec.inspectOriginalPredicate(original, source.first().getSourceId());
        if (equality.isEmpty()) return Optional.empty();
        var accepted = SourceSnapshotCodec.decode(source.snapshot(), source.first().getCatalog());
        var qualification = ports.scalarQualification(session, accepted, equality.orElseThrow());
        if (qualification.isEmpty()) return Optional.empty();
        var proof = qualification.orElseThrow();
        // Use the existing tenant placement policy, not the qualifier's self-selected endpoint.
        try {
            workers.selectMatching(session.tenantId(), worker -> matches(proof.worker(), worker));
        } catch (NoAvailableWorkerException unavailable) {
            return Optional.empty(); // No scalar I/O began.
        }
        var authority = ports.forCatalog(catalogs.apply(source.name().get(0)));
        if (authority.isEmpty()) return Optional.empty();
        var connectorSession = SessionContextConverter.toConnectorSession(
                session, source.name().get(0), source.name().get(1));
        var request = new NativeDatasetReadReceiptPort.ScalarReadRequest(
                new SourceTableKey(session.tenantId(), new SchemaTableName(source.name().get(1), source.name().get(2))),
                proof.originalPin(), accepted, splits.stream().map(QuerySplit::data).toList(), original,
                proof.fieldId(), equality.orElseThrow(), NativeDatasetReadReceiptPort.ReadPlanningLimits.standard(),
                proof.worker());
        // A failure after the actual qualified call cannot be hidden by issuing a second ordinary read.
        return authority.orElseThrow().planScalarRead(connectorSession, request)
                .map(split -> scalarPlan(source, original, proof, split));
    }

    private boolean scalarEligible(QuerySession session, BoundExecutionPlan boundPlan, List<QuerySplit> splits,
            WorkerSelector workers) {
        return session != null && boundPlan != null && catalogs != null && ports != null && workers != null
                && ports.hasScalarQualification() && session.snapshotReadFence().isEmpty()
                && boundPlan.operatorBindings().isEmpty() && !splits.isEmpty()
                && splits.size() <= NativeScalarIndexReadCodec.MAX_SELECTED_OBJECTS
                && splits.stream().allMatch(split -> eligible(split.data()));
    }

    private static Optional<ScalarSource> singleScalarSource(List<QuerySplit> splits) {
        var first = splits.get(0).data();
        String sourceId = first.getSourceId();
        String[] name = sourceId.split("\\.", 3);
        if (name.length != 3) return Optional.empty();
        var snapshot = first.getFileDetail().getScanPartition().getAcceptedSnapshot();
        if (!snapshot.getDatasetUri().startsWith("s3://") || splits.stream().anyMatch(split ->
                !sourceId.equals(split.data().getSourceId()) || !first.getCatalog().equals(split.data().getCatalog())
                        || !snapshot.equals(split.data().getFileDetail().getScanPartition().getAcceptedSnapshot()))) {
            return Optional.empty();
        }
        return Optional.of(new ScalarSource(List.of(name), first, snapshot));
    }

    private static ScalarPlan scalarPlan(ScalarSource source, io.substrait.proto.Plan original,
            NativeReadReceiptPorts.ScalarQualification proof, DataSplit split) {
        var first = source.first();
        var selection = split.getFileDetail().getLanceScalarIndex();
        if (!split.hasCatalog() || !split.getCatalog().equals(first.getCatalog())
                || !first.getSourceId().equals(split.getSourceId()) || !split.getFileDetail().hasLanceScalarIndex()
                || !selection.getAcceptedSnapshot().equals(source.snapshot())
                || selection.getFieldId() != proof.fieldId()) {
            throw new IllegalStateException("Original scalar selection changed the retained source");
        }
        NativeScalarIndexReadCodec.requireOriginalPredicate(original, first.getSourceId(), selection);
        NativeScalarIndexReadCodec.requireSelection(selection, first.getCatalog());
        DataSplitProtoCodec.requireStableSplitId(split);
        return new ScalarPlan(List.of(new QuerySplit(split, List.of())), proof.worker());
    }

    /** Exact independently qualified process; called again at task placement after planning. */
    static boolean matches(NativeDatasetReadReceiptPort.ScalarReadTarget expected, WorkerInfo candidate) {
        return candidate.healthState() == org.pangrova.scheduler.api.enums.HealthState.ACTIVE
                && expected.workerId().equals(candidate.workerId()) && candidate.workerExecutionIdentity() != null
                && expected.identity().equals(candidate.workerExecutionIdentity().toProto())
                && expected.inventory().equals(candidate.capabilityInventory());
    }

    List<QuerySplit> plan(QuerySession session, BoundExecutionPlan boundPlan, List<QuerySplit> splits) {
        if (session == null || boundPlan == null || splits.isEmpty()
                || splits.stream().noneMatch(split -> eligible(split.data()))) {
            return splits;
        }
        boolean retainedDataset = session.snapshotReadFence().isPresent();
        if (catalogs == null || ports == null || !boundPlan.operatorBindings().isEmpty()) {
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
            var authority = ports.forCatalog(catalogs.apply(catalogName));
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
