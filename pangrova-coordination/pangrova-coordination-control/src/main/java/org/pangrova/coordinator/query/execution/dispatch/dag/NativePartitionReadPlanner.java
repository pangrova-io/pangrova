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
import org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec;
import org.pangrova.protocol.catalog.NativeOfficialIndexReadCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.NativeScalarIndexReadCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.api.session.QuerySession;

import static org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.requiresPartitionReceiptPlanning;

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
        if (catalogs != null && ports != null) ports.bindExtentCatalogLookup(catalogs);
    }

    record ScalarPlan(List<QuerySplit> splits, NativeDatasetReadReceiptPort.ScalarReadTarget target) {}

    private record RetainedIndexSource(List<String> name, DataSplit first,
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef snapshot) {}

    record OfficialPlan(List<QuerySplit> splits, NativeDatasetReadReceiptPort.OfficialReadTarget target) {}

    /** The original ranked intent is semantic. Only its absent declaration may continue as ordinary code. */
    Optional<OfficialPlan> planOfficial(QuerySession session, BoundExecutionPlan boundPlan, List<QuerySplit> splits,
            WorkerSelector workers, boolean wholeRoot) {
        final io.substrait.proto.Plan original;
        try {
            original = SubstraitPlanCodec.parse(boundPlan.planBytes());
        } catch (InvalidProtocolBufferException malformed) {
            return Optional.empty(); // The existing original plan path validates it independently.
        }
        if (!NativeOfficialIndexReadCodec.declares(original)) return Optional.empty();
        var intent = NativeOfficialIndexReadCodec.inspect(original);
        if (!wholeRoot || session == null || catalogs == null || ports == null || workers == null
                || session.snapshotReadFence().isPresent() || !boundPlan.operatorBindings().isEmpty()
                || splits.isEmpty() || splits.size() > NativeOfficialIndexReadCodec.MAX_SELECTED_OBJECTS
                || splits.stream().anyMatch(split -> !requiresPartitionReceiptPlanning(split.data()))) {
            throw new IllegalStateException("Official ranked read requires its one complete original retained stage");
        }
        var source = singleRetainedIndexSource(splits)
                .filter(retained -> retained.snapshot().getDatasetUri().startsWith("s3://")).orElseThrow(() ->
                    new IllegalStateException("Original official ranked cohort is not one retained S3 source"));
        if (!source.first().getSourceId().equals(intent.getSourceId())) {
            throw new IllegalStateException("Original official ranked plan differs from its retained source");
        }
        var accepted = SourceSnapshotCodec.decode(source.snapshot(), source.first().getCatalog());
        var key = new SourceTableKey(session.tenantId(),
                new SchemaTableName(source.name().get(1), source.name().get(2)));
        var proof = ports.officialQualification(session, key, accepted, intent).orElseThrow(() ->
                new IllegalStateException("No independently qualified original official ranked Worker"));
        workers.selectMatching(session.tenantId(), worker -> matches(proof.worker(), worker));
        var authority = ports.forCatalog(catalogs.apply(source.name().get(0))).orElseThrow(() ->
                new IllegalStateException("Original official ranked read authority unavailable"));
        var connectorSession = SessionContextConverter.toConnectorSession(
                session, source.name().get(0), source.name().get(1));
        var request = new NativeDatasetReadReceiptPort.OfficialReadRequest(
                key, proof.originalPin(), accepted, splits.stream().map(QuerySplit::data).toList(), original,
                NativeDatasetReadReceiptPort.ReadPlanningLimits.standard(), proof.worker());
        var selected = authority.planOfficialRead(connectorSession, request);
        if (!selected.hasCatalog() || !source.first().getCatalog().equals(selected.getCatalog())
                || !selected.hasFileDetail() || !selected.getFileDetail().hasLanceOfficialIndex()
                || !selected.getFileDetail().getLanceOfficialIndex().getAcceptedSnapshot().equals(source.snapshot())
                || !NativeOfficialIndexReadCodec.split(source.first().getSourceId(),
                        selected.getFileDetail().getLanceOfficialIndex(), original).equals(selected)) {
            throw new IllegalStateException("Original official ranked selection changed its retained source/semantics");
        }
        DataSplitProtoCodec.requireStableSplitId(selected);
        return Optional.of(new OfficialPlan(List.of(new QuerySplit(selected, List.of())), proof.worker()));
    }

    /**
     * Keep a protected equality scan intact before source work units create an exchange.
     * This is a topology hint only. It neither acquires a pin nor authorizes any split.
     * The final bound predicate, complete source roster and current Worker are checked by tryScalar.
     */
    boolean prefersScalarRoot(org.pangrova.planner.analysis.PlannedQuery plan) {
        if (ports == null || !ports.hasScalarQualification() || catalogs == null
                || !plan.isAppendOnlyScanCompatible()) return false;
        var scope = plan.singleScanPredicates().orElse(null);
        if (scope == null || scope.predicates().size() != 1
                || !(scope.predicates().get(0) instanceof org.pangrova.connector.api.index.predicate.EqualTo equal)
                || !(equal.value() instanceof Long)) return false;
        var catalog = catalogs.apply(scope.table().catalog());
        var warehouse = catalog.providerProperties().getOrDefault("warehouse", "");
        return catalog.type() == org.pangrova.metadata.api.enums.CatalogType.CONNECTOR
                && org.pangrova.connector.api.enums.ConnectorFormat.LANCE.connectorId().equals(catalog.provider())
                && (warehouse.startsWith("s3://") || warehouse.startsWith("oss://"));
    }

    /** Called only for the actual ordinary whole root stage, before any task issuance. */
    Optional<ScalarPlan> tryScalar(QuerySession session, BoundExecutionPlan boundPlan, List<QuerySplit> splits,
            WorkerSelector workers) {
        if (!scalarEligible(session, boundPlan, splits, workers)) return Optional.empty();
        var candidate = singleRetainedIndexSource(splits);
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
        var key = new SourceTableKey(session.tenantId(),
                new SchemaTableName(source.name().get(1), source.name().get(2)));
        var qualification = ports.scalarQualification(session, key, accepted, equality.orElseThrow());
        if (qualification.isEmpty()) return Optional.empty();
        var proof = qualification.orElseThrow();
        if (!proof.worker().profile().accepts(accepted.datasetUri())) {
            throw new IllegalStateException("Scalar Worker storage profile differs from retained source");
        }
        // Use the existing tenant placement policy, not the qualifier's self-selected endpoint.
        try {
            workers.selectMatching(session.tenantId(), worker -> matches(proof.worker(), worker));
        } catch (NoAvailableWorkerException unavailable) {
            return Optional.empty(); // No scalar I/O began.
        }
        var planner = proof.planner().or(() -> ports.forCatalog(catalogs.apply(source.name().get(0)))
                .map(port -> port::planScalarRead));
        if (planner.isEmpty()) return Optional.empty();
        var connectorSession = SessionContextConverter.toConnectorSession(
                session, source.name().get(0), source.name().get(1));
        var request = new NativeDatasetReadReceiptPort.ScalarReadRequest(
                key, proof.originalPin(), accepted, splits.stream().map(QuerySplit::data).toList(), original,
                proof.fieldId(), equality.orElseThrow(), NativeDatasetReadReceiptPort.ReadPlanningLimits.standard(),
                proof.worker());
        // A failure after the actual qualified call cannot be hidden by issuing a second ordinary read.
        return planner.orElseThrow().plan(connectorSession, request)
                .map(split -> scalarPlan(source, original, proof, split));
    }

    private boolean scalarEligible(QuerySession session, BoundExecutionPlan boundPlan, List<QuerySplit> splits,
            WorkerSelector workers) {
        return session != null && boundPlan != null && catalogs != null && ports != null && workers != null
                && ports.hasScalarQualification() && session.snapshotReadFence().isEmpty()
                && boundPlan.operatorBindings().isEmpty() && !splits.isEmpty()
                && splits.size() <= NativeScalarIndexReadCodec.MAX_SELECTED_OBJECTS
                && splits.stream().allMatch(split -> requiresPartitionReceiptPlanning(split.data())
                        && !NativeLanceExtentPartitionCodec.isCandidate(split.data()));
    }

    private static Optional<RetainedIndexSource> singleRetainedIndexSource(List<QuerySplit> splits) {
        var first = splits.get(0).data();
        String sourceId = first.getSourceId();
        String[] name = sourceId.split("\\.", 3);
        if (name.length != 3) return Optional.empty();
        var snapshot = first.getFileDetail().getScanPartition().getAcceptedSnapshot();
        var uri = snapshot.getDatasetUri();
        if (!(uri.startsWith("s3://") || uri.startsWith("oss://")) || splits.stream().anyMatch(split ->
                !sourceId.equals(split.data().getSourceId()) || !first.getCatalog().equals(split.data().getCatalog())
                        || !snapshot.equals(split.data().getFileDetail().getScanPartition().getAcceptedSnapshot()))) {
            return Optional.empty();
        }
        return Optional.of(new RetainedIndexSource(List.of(name), first, snapshot));
    }

    private static ScalarPlan scalarPlan(RetainedIndexSource source, io.substrait.proto.Plan original,
            NativeReadReceiptPorts.ScalarQualification proof, DataSplit split) {
        var first = source.first();
        var selection = split.getFileDetail().getLanceScalarIndex();
        if (!split.hasCatalog() || !split.getCatalog().equals(first.getCatalog())
                || !first.getSourceId().equals(split.getSourceId()) || !split.getFileDetail().hasLanceScalarIndex()
                || !selection.getAcceptedSnapshot().equals(source.snapshot())
                || selection.getFieldId() != proof.fieldId()
                || !selection.getResidualCoverageSha256().equals(proof.residualSha256())) {
            throw new IllegalStateException("Original scalar selection changed the retained source");
        }
        NativeScalarIndexReadCodec.requireOriginalPredicate(original, first.getSourceId(), selection);
        NativeScalarIndexReadCodec.requireSelection(selection, first.getCatalog(), proof.worker().profile());
        DataSplitProtoCodec.requireStableSplitId(split);
        return new ScalarPlan(List.of(new QuerySplit(split, List.of())), proof.worker());
    }

    /** Exact independently qualified process; called again at task placement after planning. */
    static boolean matches(NativeDatasetReadReceiptPort.QualifiedIndexReadTarget expected, WorkerInfo candidate) {
        return candidate.healthState() == org.pangrova.scheduler.api.enums.HealthState.ACTIVE
                && expected.workerId().equals(candidate.workerId()) && candidate.workerExecutionIdentity() != null
                && expected.identity().equals(candidate.workerExecutionIdentity().toProto())
                && expected.inventory().equals(candidate.capabilityInventory());
    }

    /** A hidden row projection or an independent selected reader does not grant SQL access to OSS. */
    static void requireOssMutationOwner(String execution, boolean terminal,
            org.pangrova.execution.stage.QueryExecutionScope scope, DataSplit split) {
        if (NativeLanceExtentPartitionCodec.isCandidate(split)) {
            if (scope == null || scope.writeConfig() != null
                    || !(scope.execution() instanceof org.pangrova.execution.authority.StageExecutionContext.Live live)
                    || !execution.equals(live.executionId()) || live.materializationScan().isPresent()
                    || live.sdkWrite().isPresent() || !requiresPartitionReceiptPlanning(split)) {
                throw new IllegalArgumentException("Typed extent requires its original live ordinary SELECT");
            }
            return;
        }
        if (!org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract.isCandidate(split)) return;
        if (terminal || scope == null || scope.writeConfig() == null
                || !(scope.execution() instanceof org.pangrova.execution.authority.StageExecutionContext.Live live)
                || !execution.equals(live.executionId()) || live.materializationScan().isPresent()
                || live.sdkWrite().isPresent() || !requiresPartitionReceiptPlanning(split)) {
            throw new IllegalArgumentException("OSS target scan requires its original live mutation execution");
        }
        var write = scope.writeConfig();
        if (!"LANCE".equalsIgnoreCase(write.fileFormat()) || !write.targetTable().equals(split.getSourceId())
                || !("UPDATE".equals(write.writeMode()) || "MERGE".equals(write.writeMode()))) {
            throw new IllegalArgumentException("OSS target scan belongs to another statement");
        }
        var binding = write.decodeOutputBinding().getLance();
        var parent = split.getFileDetail().getScanPartition().getAcceptedSnapshot();
        if (!org.pangrova.protocol.catalog.LanceOrdinaryFilePlan.matchesMode(binding, write.writeMode())
                || binding.hasOriginalInputAllocation() || binding.hasOriginalInputTask()
                || !binding.getBaseSnapshot().equals(parent) || !binding.getCatalog().equals(split.getCatalog())
                || !parent.getTenantId().equals(live.tenantId())
                || !binding.getSchemaFenceSha256().equals(parent.getPhysicalSchemaSha256())) {
            throw new IllegalArgumentException("OSS target scan differs from the authorized write parent");
        }
        org.pangrova.protocol.catalog.LanceOrdinaryFilePlan.requireStableMutationParent(binding);
    }

    List<QuerySplit> plan(QuerySession session, BoundExecutionPlan boundPlan, List<QuerySplit> splits) {
        if (splits.stream().anyMatch(item -> item.data().getFileDetail().getScanPartition().hasExternalLance())) {
            if (splits.size() != 1 || boundPlan == null || !boundPlan.operatorBindings().isEmpty()
                    || session == null || session.snapshotReadFence().isPresent()) {
                throw new SecurityException("External Lance requires a single protected SELECT");
            }
            var split = splits.get(0);
            var projected = org.pangrova.protocol.catalog.ExternalLanceReadQualification.project(split.data(),
                    com.google.protobuf.ByteString.copyFrom(boundPlan.planBytes()));
            return List.of(new QuerySplit(projected, split.filePaths(), split.estimatedPlacementWeight()));
        }
        if (session == null || boundPlan == null || splits.isEmpty()
                || splits.stream().noneMatch(split -> requiresPartitionReceiptPlanning(split.data()))) {
            return splits;
        }
        boolean retainedDataset = session.snapshotReadFence().isPresent();
        boolean exactRequired = retainedDataset || splits.stream()
                .anyMatch(split -> NativeLanceExtentPartitionCodec.isCandidate(split.data()));
        if (catalogs == null || ports == null || !boundPlan.operatorBindings().isEmpty()) {
            if (exactRequired) {
                throw new IllegalStateException("Retained source requires its ordinary Native receipt planner");
            }
            return splits;
        }
        var projected = projection(boundPlan, splits, exactRequired);
        if (projected.isEmpty()) return splits;
        var resolved = authorities(splits, exactRequired);
        if (resolved.isEmpty()) return splits;
        var projection = projected.orElseThrow();
        var authorities = resolved.orElseThrow();
        var planned = new ArrayList<QuerySplit>(splits.size());
        for (QuerySplit split : splits) {
            DataSplit data = split.data();
            if (!requiresPartitionReceiptPlanning(data)) {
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
                if (requiresPartitionReceiptPlanning(split.data())) projection.requireSplit(split.data());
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
            if (!requiresPartitionReceiptPlanning(data)) continue;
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

}
