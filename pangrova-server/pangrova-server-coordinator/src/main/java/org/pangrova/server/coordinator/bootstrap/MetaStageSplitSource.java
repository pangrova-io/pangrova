package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.coordinator.query.execution.split.StageSplitSource;
import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.governance.api.quality.QualityReadRequest;
import org.pangrova.planner.analysis.PlanFragment;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/** Stage selection for the dedicated Meta host. An unbound table cannot be resolved by a live name. */
record MetaStageSplitSource(CoordinatorMetaCatalogAuthority catalogs,
        MetaIcebergStageSplits iceberg, Function<String, QueryStateMachine> states,
        Optional<MetaIcebergNativeMembership> nativeMembership) implements StageSplitSource {
    MetaStageSplitSource(CoordinatorMetaCatalogAuthority catalogs, MetaIcebergStageSplits iceberg,
            Function<String, QueryStateMachine> states) {
        this(catalogs, iceberg, states, Optional.empty());
    }

    @Override
    public List<QuerySplit> fetchAndFilterSplits(PlanFragment fragment, List<SplitSourceDescriptor> sources,
            Map<String, Long> snapshotOverrides, QuerySession session, FileGranularity fileGranularity) {
        if (!sources.isEmpty() || !snapshotOverrides.isEmpty()) {
            throw new SecurityException("Missing authenticated physical source selection");
        }
        return List.of();
    }

    @Override
    public void requireSelectedEmpty(SplitSourceDescriptor source, QuerySession session) {
        var state = states.apply(session.queryId());
        var owner = session.queryAuthority().orElseThrow();
        var proof = source.relationAuthority().empty().orElseThrow();
        var selected = proof.declaration();
        if (state == null || state.connectorAuthority() != owner || owner.isClosed()
                || !state.hasJournalOwnership() || !state.isOwnedBy(selected.principal())
                || !selected.tenant().equals(session.tenantId())
                || !selected.principal().equals(session.userIdentity().principal()) || source.stableRowId()
                || MetaQualityRead.current(state, states).isPresent() || !session.sourceSnapshots().isEmpty()) {
            throw new SecurityException("Selected empty stage lost its original admitted query");
        }
        try (var ignored = owner.enterOperation()) {
            var binding = source.readBinding().orElseThrow();
            proof.requireBinding(binding);
            var access = catalogs.read(selected.tenant(), selected.principal());
            var original = catalogs.paimon().orElseThrow().requireEmpty(access, proof, owner);
            if (!original.equals(binding)
                    || !source.tableColumns().equals(binding.declaration().requireExactDeclaration().columns())) {
                throw new SecurityException("Empty Paimon read changed after original policy evaluation");
            }
        }
    }

    @Override
    public SelectedSplit prepareSelected(SplitSourceDescriptor source, QuerySession session) {
        return prepareSelected(source, session,Optional.empty());
    }

    @Override
    public SelectedSplit prepareSelected(SplitSourceDescriptor source, QuerySession session,
            Optional<org.pangrova.planner.analysis.ScanPredicates> predicates) {
        var state = states.apply(session.queryId());
        var owner = session.queryAuthority().orElseThrow();
        var selected = source.relationAuthority().selected().orElseThrow();
        if (state == null || state.connectorAuthority() != owner || owner.isClosed()
                || !state.hasJournalOwnership() || !state.isOwnedBy(selected.principal())
                || !selected.tenant().equals(session.tenantId())
                || !selected.principal().equals(session.userIdentity().principal())
                || !selected.identity().equals(source.readBinding().orElseThrow()
                        .schemaIdentity().orElseThrow().tableIdentity())) {
            throw new SecurityException("Selected stage lost the original admitted query");
        }
        try (var ignored = owner.enterOperation()) {
            var revision = session.sqlSessionAdmission().map(admitted -> {
                admitted.requireQuery(session);
                return admitted.state().selection();
            });
            var manual = MetaQualityRead.current(state, states);
            var counted = requireSelection(session.sourceSnapshots(), selected.name(), selected.snapshot(),
                    manual.map(plan -> plan.request()));
            if (selected.queryPin().orElse(null) instanceof MetaMaterializationNativeRead.Context context) {
                if (!context.queryId().equals(session.queryId()) || manual.isPresent() || counted.isPresent()
                        || source.stableRowId()
                        || source.constraint() == org.pangrova.connector.api.metadata.Constraint.NONE
                        || !source.tableColumns().equals(source.readBinding().orElseThrow()
                                .declaration().requireExactDeclaration().columns())) {
                    throw new SecurityException("Changed original private materialization stage");
                }
                var prepared = context.plan(selected, nativeMembership.orElseThrow(
                        () -> new SecurityException("Missing qualified read-only native proof archive")));
                var roster = prepared.stream().map(QuerySplit::data).toList();
                return new SelectedSplit(prepared, raw -> {
                    if (states.apply(session.queryId()) != state || owner.isClosed() || raw.length == 0) {
                        throw new SecurityException("Private materialization lost its original query");
                    }
                    state.bindSelectedReadPlan(owner, new MetaMaterializationReadEvidence(selected, context,
                            Sha256Digests.sha256Hex(raw), roster));
                });
            }
            if (org.pangrova.connector.api.enums.ConnectorFormat.PAIMON.formatName()
                    .equals(selected.identity().format())) {
                var binding = source.readBinding().orElseThrow();
                if (manual.isPresent() || counted.isPresent() || source.stableRowId()
                        || source.constraint() == org.pangrova.connector.api.metadata.Constraint.NONE
                        || !source.constraint().getDomains().isEmpty()
                        || !source.tableColumns().equals(binding.declaration().requireExactDeclaration().columns())) {
                    throw new SecurityException("Paimon requires its complete selected foreground read");
                }
                var access = catalogs.read(selected.tenant(), selected.principal());
                catalogs.paimon().orElseThrow().requireOwner(access, selected, owner);
                var originals = catalogs.paimon().orElseThrow().prepare(catalogs, access,
                        new org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection(binding, selected));
                var roster = new java.util.ArrayList<MetaPaimonReadEvidence.Member>(originals.size());
                var prepared = new java.util.ArrayList<QuerySplit>(originals.size());
                for (var original : originals) {
                    var split = original.submissionSplit();
                    roster.add(new MetaPaimonReadEvidence.Member(split, Math.toIntExact(original.candidate().ordinal())));
                    prepared.add(QuerySplit.fromScanMetadata(split, List.of(original.member().uri()), original.member().bytes(),
                            split.getFileDetail().getPhysicalFileScan().getPhysicalRows()));
                }
                var issued = List.copyOf(roster);
                return new SelectedSplit(prepared, raw -> {
                    if (states.apply(session.queryId()) != state || owner.isClosed() || raw.length == 0) {
                        throw new SecurityException("Paimon stage lost its issuing query");
                    }
                    state.bindSelectedReadPlan(owner, new MetaPaimonReadEvidence(catalogs, selected,
                            Sha256Digests.sha256Hex(raw), issued, revision));
                });
            }
            if (org.pangrova.connector.api.enums.ConnectorFormat.LANCE.formatName()
                    .equals(selected.identity().format())) {
                if (manual.isPresent() || counted.isPresent() || source.stableRowId()
                        || source.constraint() == org.pangrova.connector.api.metadata.Constraint.NONE
                        || !source.constraint().getDomains().isEmpty()) {
                    throw new SecurityException("External Lance expects one complete foreground read");
                }
                var access = catalogs.read(selected.tenant(), selected.principal());
                var plan = catalogs.externalLance().orElseThrow().require(access, selected);
                var binding = plan.declaration().binding();
                if (!source.readBinding().orElseThrow().equals(binding)
                        || !source.tableColumns().equals(binding.declaration().requireExactDeclaration().columns())) {
                    throw new SecurityException("External declaration changed after policy evaluation");
                }
                var split = plan.split();
                var scan = split.getFileDetail().getScanPartition();
                var bytes = scan.getExactReadReceipts().getObjects(0).getRevision().getSizeBytes();
                var prepared = QuerySplit.fromScanMetadata(split, List.of(split.getOpaqueLocation()),
                        bytes, scan.getPhysicalRows());
                return new SelectedSplit(prepared, raw -> {
                    if (states.apply(session.queryId()) != state || owner.isClosed() || raw.length == 0) {
                        throw new SecurityException("External Lance stage lost its issuing query");
                    }
                    state.bindSelectedReadPlan(owner, new MetaExternalLanceEvidence(catalogs, selected,
                            Sha256Digests.sha256Hex(raw), revision));
                });
            }
            var predicate = manual.isEmpty() && counted.isEmpty() ? predicates.filter(p->p.table().equals(selected.name()))
                    .flatMap(p->MetaScalarSelection.predicate(state.getSql(),p)):Optional.<org.pangrova.connector.api.index.predicate.EqualTo>empty();
            var prepared = iceberg.prepare(source, session, manual, predicate);
            counted.ifPresent(snapshot -> {
                var data = prepared.split().data();
                if (!snapshot.equals(new SourceSnapshot(data.getConnectorId(), data.getSourceSnapshot()))) {
                    throw new SecurityException("Sample source differs from the completed count");
                }
            });
            return new SelectedSplit(prepared.split(), bytes -> {
                if (states.apply(session.queryId()) != state || owner.isClosed() || bytes.length == 0) {
                    throw new SecurityException("Selected stage no longer belongs to this query");
                }
                state.bindSelectedReadPlan(owner, new MetaIcebergReadEvidence(selected, prepared.target(),
                        prepared.input(), Sha256Digests.sha256Hex(bytes), prepared.split().data(), revision,
                        prepared.quality(), prepared.index()));
            });
        }
    }

    /** Only a live sample child may carry the exact selector produced by the count child. */
    static Optional<SourceSnapshot> requireSelection(Map<String, Long> selectors, QualifiedTableName table,
            long snapshot, Optional<QualityReadRequest> manual) {
        var samples = manual.filter(read -> read.type() == QualityQueryType.SAMPLES);
        if (samples.isEmpty()) {
            if (selectors.isEmpty()) return Optional.empty();
            throw new SecurityException("Only quality samples may pin the exact counted snapshot");
        }
        String key = PlanningSnapshotSelectors.tableKey(table.catalog(), table.schema(), table.table());
        var sources = samples.orElseThrow().sources();
        var counted = sources.get(key);
        if (!selectors.equals(Map.of(key, snapshot)) || sources.size() != 1 || counted == null
                || !Long.toString(snapshot).equals(counted.identity()) || counted.connectorId() == null) {
            throw new SecurityException("Sample selection differs from the completed count");
        }
        return Optional.of(counted);
    }
}
