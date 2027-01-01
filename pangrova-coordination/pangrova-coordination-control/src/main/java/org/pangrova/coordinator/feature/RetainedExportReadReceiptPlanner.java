package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetPhysicalLocator;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation.ReadCandidate;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService.OrdinaryExportPlanner;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ReadPlanningLimits;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.DataSplit;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;

/** Bounded original retained vector metadata, explicitly separate from Native task admission. */
final class RetainedExportReadReceiptPlanner {
    private RetainedExportReadReceiptPlanner() {}

    private record SourceContext(ConnectorSession session, RetainedCatalogDeployment deployment,
            ObjectLocation route, AcceptedSourceSnapshotRef publication, OrdinaryExportPlanner planner) {
        private SourceContext {
            publication = AcceptedSourceSnapshotRef.newBuilder(publication).build();
        }
        @Override public AcceptedSourceSnapshotRef publication() {
            return AcceptedSourceSnapshotRef.newBuilder(publication).build();
        }
    }

    static List<DataSplit> prepare(Version version, List<SourceHoldStatus> members, List<ReadCandidate> candidates,
            NativeReadReceiptPorts authorities, TrainingDatasetSourceRetention retention,
            Optional<OrdinaryExportPlanner> ordinary) {
        var holds = new HashMap<String, SourceHoldStatus>();
        for (var member : members) {
            if (holds.putIfAbsent(member.hold().source().id(), member) != null) {
                throw new IllegalStateException("Repeated retained export source");
            }
        }
        var contexts = new HashMap<String, SourceContext>();
        long capacity = SplitPlanningBudget.DEFAULT_MAX_ENCODED_METADATA_BYTES;
        if (candidates.size() > capacity / NativeDatasetReadPlanCodec.MAX_METADATA_BYTES) {
            throw new IllegalStateException("Retained export exceeds its existing window metadata budget");
        }
        var budget = new SplitPlanningBudget.EncodedMetadataBudget(capacity);
        // Resolve the complete retained cohort before the first receipt planning call.
        for (var candidate : candidates) {
            var split = candidate.split();
            var member = java.util.Objects.requireNonNull(holds.get(split.getSourceId()), "Original retained source");
            var hold = member.hold();
            DatasetSelectedSourceEvidence.requireSplit(hold, split);
            boolean lance = ConnectorFormat.LANCE.formatName().equals(hold.source().format())
                    && hold.source().location().startsWith("s3://");
            if (lance != DurableSourceReadPreparation.ordinaryS3Lance(split)
                    || lance && (candidate.page().isEmpty()
                            || version.definition().strategy() != TrainingDatasetReadStrategy.MATERIALIZED)) {
                throw new IllegalStateException("Ordinary Lance requires its original materialized export page");
            }
            candidate.projection().requireSplit(split);
            var source = contexts.computeIfAbsent(split.getSourceId(), ignored ->
                    sourceContext(version, member, authorities, retention, candidate, lance, ordinary));
            requireCurrent(candidate.deadline());
            requireOriginalPartition(version, hold, split, source);
        }
        var selected = new ArrayList<DataSplit>(candidates.size());
        for (var candidate : candidates) {
            var split = candidate.split();
            var source = contexts.get(split.getSourceId());
            // The current SDK result has no consumed-byte counter. Do NOT return an
            // uncertain or unused reservation: the full requested cap remains charged.
            int grant = budget.reserve(Math.toIntExact(NativeDatasetReadPlanCodec.MAX_METADATA_BYTES));
            if (grant <= 0) {
                throw new IllegalStateException("Retained export exhausted its existing window metadata budget");
            }
            var limits = new ReadPlanningLimits(candidate.deadline(), grant);
            var descriptor = source.deployment().descriptor();
            requireCurrent(candidate.deadline());
            var actual = source.planner().plan(descriptor, source.session(), candidate, limits);
            requireCurrent(candidate.deadline());
            DatasetSelectedSourceEvidence.requirePartitionReceipts(actual, source.route());
            source.deployment().verifyCurrent();
            selected.add(actual);
        }
        return List.copyOf(selected);
    }

    private static SourceContext sourceContext(Version version, SourceHoldStatus member,
            NativeReadReceiptPorts authorities, TrainingDatasetSourceRetention retention, ReadCandidate candidate,
            boolean lance, Optional<OrdinaryExportPlanner> ordinary) {
        long deadline = candidate.deadline();
        requireCurrent(deadline);
        var hold = member.hold();
        var session = TrainingDatasetSourceRetention.retainedSession(version, hold.source());
        var name = TrainingDatasetSourceRetention.name(hold.source());
        var deployment = retention.deployment(name, session, hold.catalogSha256());
        if (lance) {
            var planner = ordinary.orElseThrow(() ->
                    new IllegalStateException("Missing ordinary Lance job receipt authority"));
            // A current connector head cannot stand in for this held version after a later append.
            // The first frozen partition fixes the publication for the entire source. Each partition
            // is checked independently against the authorized Meta hold before the first SDK call.
            retention.validate(version, member);
            var route = DatasetNativePartitionPlan.retainedSourceRoute(deployment.descriptor(), hold.source().location());
            var publication = candidate.split().getFileDetail().getScanPartition().getAcceptedSnapshot();
            deployment.verifyCurrent();
            return new SourceContext(session, deployment, route, publication, planner);
        }
        var metadata = deployment.serving().getMetadata(session);
        var table = metadata.getTableHandle(session, new SchemaTableName(name.schema(), name.table()));
        if (table == null) throw new IllegalStateException("Retained source table disappeared");
        var selected = metadata.bindRead(session, table.withTimeTravelSnapshot(hold.source().snapshot()));
        // Existing connector MATERIALIZATION_INPUT capability is mandatory. An ordinary
        // snapshot or private metadata candidate cannot implicitly activate it.
        TrainingDatasetSourceRetention.requireRetainedSnapshotUse(
                metadata, session, selected, version.definition().strategy());
        deployment.verifyCurrent();
        metadata.validateReadBinding(session, selected);
        if (!hold.readIdentity().equals(selected.sourceIdentity())
                || selected.snapshotId().isEmpty()
                || !hold.source().snapshot().equals(Long.toString(selected.snapshotId().orElseThrow()))) {
            throw new IllegalStateException("Retained export source differs from its original selection");
        }
        var accepted = metadata.retainedPublication(session, selected).orElseThrow(
                () -> new IllegalStateException("Retained export lacks its original accepted publication"));
        var descriptor = deployment.descriptor();
        var route = DatasetNativePartitionPlan.retainedSourceRoute(descriptor, hold.source().location());
        var publication = SourceSnapshotCodec.encode(accepted, CatalogExecutionBindingFactory.from(descriptor));
        var port = authorities.forCatalog(descriptor).orElseThrow(
                () -> new IllegalStateException("Retained export lacks its original Native receipt authority"));
        deployment.verifyCurrent();
        requireCurrent(deadline);
        return new SourceContext(session, deployment, route, publication, (catalog, connector, read, limits) ->
                port.planReadSplit(connector, read.split(), read.projection(), limits));
    }

    private static void requireOriginalPartition(Version version, DatasetSourceHold hold, DataSplit split,
            SourceContext source) {
        DatasetSelectedSourceEvidence.requirePartitionPublication(split, source.publication());
        DatasetSelectedSourceEvidence.requirePartitionRoute(split, source.route());
        DatasetPhysicalLocator.requireHeldPartition(version.definition().key().id().tenantId(), hold,
                source.route().revisionScopeSha256(), split);
    }

    private static void requireCurrent(long deadline) {
        if (System.currentTimeMillis() >= deadline) {
            throw new IllegalStateException("Retained export metadata exceeded its original task deadline");
        }
    }
}
