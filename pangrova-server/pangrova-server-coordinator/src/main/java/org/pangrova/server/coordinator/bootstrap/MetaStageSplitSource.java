package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SelectedTableRead;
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
        var selected = proof;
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
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection original;
            if (proof instanceof org.pangrova.connector.api.metadata.EmptyPaimonReadProof paimon) {
                original=catalogs.paimon().orElseThrow().requireEmpty(access,paimon,owner);
            } else if (proof instanceof MetaIcebergEmptyRead iceberg) {
                original=iceberg.recheck(access,owner);
            } else {
                throw new SecurityException("Unrecognized original empty source");
            }
            if (!original.equals(binding)
                    || !source.tableColumns().equals(binding.declaration().requireExactDeclaration().columns())) {
                throw new SecurityException("Empty source changed after original policy evaluation");
            }
        }
    }

    @Override
    public SelectedSplit prepareSelectedMaterialization(SplitSourceDescriptor source,QuerySession session) {
        var selected=source.relationAuthority().selected().orElseThrow();
        if(selected.queryPin().orElse(null) instanceof MetaMaterializationIntervalPlanning.BaseContext)
            throw new SecurityException("Interval base requires both original physical roles");
        if(selected.queryPin().orElse(null) instanceof MetaMaterializationNativeRead.Context dependency
                &&dependency.request.dependency().isPresent())return prepareDependencyMaterialization(source,session,selected,dependency);
        requireMaterializationSource(session,selected.name(),selected.deployment().incarnation(),
                java.util.UUID.fromString(selected.identity().formatTableUuid()),selected.headRevision());
        // No generic read/index/AI optimizer may substitute a private write's
        // original source. Actual SDK + original archive enumerates the member.
        var state=states.apply(session.queryId());
        var owner=session.queryAuthority().orElseThrow();
        try(var ignored=owner.enterOperation()){
            var revision=session.sqlSessionAdmission().map(admitted->{
                admitted.requireQuery(session);
                return admitted.state().selection();
            });
            var prepared=iceberg.prepareMaterialization(source,session,nativeMembership);
            return new SelectedSplit(prepared.splits(),raw->{
                if(states.apply(session.queryId())!=state||owner.isClosed()||raw.length==0)throw new SecurityException("Changed private write owner");
                if(prepared.input().nativeEvidence().isPresent()){
                    state.bindSelectedReadPlan(owner,new MetaNativeMaterializationInputEvidence(selected,prepared.target(),
                            prepared.input(),Sha256Digests.sha256Hex(raw),prepared.splits().stream().map(QuerySplit::data).toList(),revision));
                }else{
                    if(prepared.splits().size()!=1)throw new SecurityException("Unexpected signed original roster");
                    state.bindSelectedReadPlan(owner,new MetaIcebergReadEvidence(selected,prepared.target(),prepared.input(),
                        Sha256Digests.sha256Hex(raw),prepared.splits().get(0).data(),revision,Optional.empty(),Optional.empty()));
                }
            });
        }
    }

    /** Two original complete physical roles from a single accepted interval DDL. */
    @Override public SelectedSplit prepareIntervalMaterialization(List<SplitSourceDescriptor> sources,QuerySession session){
        var state=states.apply(session.queryId());var owner=session.queryAuthority().orElseThrow();
        var authority = session.originalStatementAuthority().orElseThrow();
        org.pangrova.metastore.client.MaterializationDefinitionClient.Intent intent;
        if (authority instanceof MetaScheduledMaterializationRun run) {
            if (state == null || state.scheduledMaterializationRefresh().orElse(null) != run
                    || session.sqlSessionAdmission().isPresent()) throw new SecurityException("Changed scheduled interval owner");
            intent = run.refresh();
        } else {
            var admitted = session.sqlSessionAdmission().orElseThrow();
            if (authority != admitted) throw new SecurityException("Changed interval owner");
            admitted.requireQuery(session);
            intent = CoordinatorMetaSqlSessionAdmission.requireRefresh(admitted);
        }
        if(state==null||state.connectorAuthority()!=owner||owner.isClosed()||state.isTerminal()||!state.hasJournalOwnership()
                ||!state.hasJournalPublisher()||session.internalMaterializationExecution()||session.stageImportWrite().isPresent()
                ||sources.size()!=2||intent.interval().isEmpty()||!intent.owner().anchor().equals(state.journalGrant())
                ||sources.stream().anyMatch(source->source.stableRowId()||source.constraint()==org.pangrova.connector.api.metadata.Constraint.NONE
                        ||!source.tableColumns().equals(source.readBinding().orElseThrow().declaration().requireExactDeclaration().columns())))
            throw new SecurityException("Changed original interval writer stage");
        var selections=sources.stream().map(source->source.relationAuthority().selected().orElseThrow()).toList();
        var base=selections.stream().filter(selected->selected.queryPin().orElse(null) instanceof MetaMaterializationIntervalPlanning.BaseContext)
                .reduce((left,right)->{throw new SecurityException("Duplicate original interval base role");}).orElseThrow();
        var target=selections.stream().filter(selected->selected!=base).findFirst().orElseThrow();
        var context=(MetaMaterializationIntervalPlanning.BaseContext)base.queryPin().orElseThrow();
        var interval=context.interval();var original=interval.original();var spec=intent.interval().orElseThrow();
        if (authority instanceof MetaScheduledMaterializationRun run) run.requireInterval(intent, interval);
        if(!context.queryId().equals(session.queryId())||target.queryPin().isPresent()||!original.request().matches(intent)
                ||!interval.plan().fingerprint().equals(spec.exactSdkIntervalSha256())||!intent.scope().tenant().equals(session.tenantId())
                ||!intent.scope().principal().equals(session.userIdentity().principal()))
            throw new SecurityException("Changed original materialization interval selection");
        try(var ignored=owner.enterOperation()){
            var physical=interval.roles(base,target);
            return new SelectedSplit(physical.ordered(),raw->{
                if(states.apply(session.queryId())!=state||owner.isClosed()||raw.length==0)throw new SecurityException("Interval task lost original owner");
                interval.requireCurrent().run();
                state.bindSelectedReadPlan(owner,new MetaIntervalMaterializationEvidence(target,base,interval,
                        Sha256Digests.sha256Hex(raw),physical.base().stream().map(QuerySplit::data).toList(),
                        physical.target().stream().map(QuerySplit::data).toList()));
            });
        }catch(java.io.IOException failure){throw new IllegalStateException("Cannot verify the original two-role materialization roster",failure);}
    }

    private SelectedSplit prepareDependencyMaterialization(SplitSourceDescriptor source,QuerySession session,SelectedTableRead selected,
            MetaMaterializationNativeRead.Context dependency){
        var state=states.apply(session.queryId());var owner=session.queryAuthority().orElseThrow();
        var authority = session.originalStatementAuthority().orElseThrow();
        org.pangrova.metastore.client.MaterializationDefinitionClient.Intent intent;
        if (authority instanceof MetaScheduledMaterializationRun run) {
            if (state == null || state.scheduledMaterializationRefresh().orElse(null) != run
                    || session.sqlSessionAdmission().isPresent()) throw new SecurityException("Changed scheduled dependency owner");
            intent = run.refresh();
            run.requireDependency(intent, dependency.request);
        } else {
            var admitted = session.sqlSessionAdmission().orElseThrow();
            if (authority != admitted) throw new SecurityException("Changed dependency owner");
            admitted.requireQuery(session);
            intent = CoordinatorMetaSqlSessionAdmission.requireRefresh(admitted);
        }
        if(state==null||state.connectorAuthority()!=owner||owner.isClosed()||state.isTerminal()||!state.hasJournalOwnership()||!state.hasJournalPublisher()
                ||session.internalMaterializationExecution()||session.stageImportWrite().isPresent()||!dependency.queryId().equals(session.queryId())
                ||!intent.owner().anchor().equals(state.journalGrant())||intent.dependency().isEmpty()
                ||!intent.dependency().orElseThrow().equals(org.pangrova.metastore.client.MaterializationDefinitionClient.DependencySeedBinding.original(dependency.request))
                ||source.stableRowId()||source.constraint()==org.pangrova.connector.api.metadata.Constraint.NONE
                ||!source.tableColumns().equals(source.readBinding().orElseThrow().declaration().requireExactDeclaration().columns()))throw new SecurityException("Changed original materialization dependency write");
        try(var ignored=owner.enterOperation()){
            var prepared=dependency.plan(selected,nativeMembership.orElseThrow(()->new SecurityException("Missing original dependency archive")));
            java.util.function.Consumer<byte[]> bind = raw -> {
                if (states.apply(session.queryId()) != state || owner.isClosed() || raw.length == 0) {
                    throw new SecurityException("Dependency writer lost original pin");
                }
                dependency.reselect();
                state.bindSelectedReadPlan(owner, new MetaMaterializationReadEvidence(prepared, Sha256Digests.sha256Hex(raw)));
            };
            return prepared.splits().isEmpty() ? SelectedSplit.empty(bind) : new SelectedSplit(prepared.splits(), bind);
        }
    }

    @Override
    public SelectedSplit prepareEmptyMaterialization(SplitSourceDescriptor source,QuerySession session) {
        var proof=source.relationAuthority().empty().orElseThrow();
        if (!(proof instanceof MetaIcebergEmptyRead empty)) {
            throw new SecurityException("Unknown empty source for private materialization");
        }
        requireMaterializationSource(session,empty.name(),empty.deployment().incarnation(),
                java.util.UUID.fromString(empty.identity().formatTableUuid()),1);
        requireSelectedEmpty(source,session);
        var state=states.apply(session.queryId());
        var owner=session.queryAuthority().orElseThrow();
        return SelectedSplit.empty(raw->{
            if (states.apply(session.queryId())!=state || owner.isClosed() || raw.length==0) {
                throw new SecurityException("Empty materialization stage lost its original owner");
            }
            state.bindEmptyMaterializationPlan(owner,new MetaEmptyMaterializationEvidence(empty,
                    Sha256Digests.sha256Hex(raw)));
        });
    }

    private void requireMaterializationSource(QuerySession session,QualifiedTableName name,String incarnation,
            java.util.UUID uuid,long head) {
        var state=states.apply(session.queryId());
        var lifetime=session.queryAuthority().orElseThrow();
        var authority=session.originalStatementAuthority().orElseThrow();
        if (state==null || state.connectorAuthority()!=lifetime || lifetime.isClosed() || state.isTerminal()
                || !state.hasJournalOwnership() || !state.hasJournalPublisher()
                || session.stageImportWrite().isPresent() || session.internalMaterializationExecution()) {
            throw new SecurityException("Missing original live materialization writer");
        }
        org.pangrova.metastore.client.MaterializationDefinitionClient.Intent intent;
        if (authority instanceof MetaScheduledMaterializationRun run) {
            if (state.scheduledMaterializationRefresh().orElse(null)!=run) throw new SecurityException("Changed refresh");
            intent=run.refresh();
        } else if (authority instanceof org.pangrova.query.api.session.SqlSessionAdmission admitted) {
            admitted.requireQuery(session);
            intent=CoordinatorMetaSqlSessionAdmission.requireRefresh(admitted);
        } else {
            throw new SecurityException("Unrecognized original materialization writer");
        }
        if(intent.interval().isPresent())
            throw new SecurityException("Original interval requires its own BEFORE/TARGET/BASE physical Worker execution plan");
        var source=new org.pangrova.metastore.client.MaterializationAuthorityClient.Source(
                new org.pangrova.metastore.client.MaterializationAuthorityClient.Name(name.catalog(),name.schema(),name.table()),
                incarnation,uuid);
        if (!(intent.operation() instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh refresh)
                || !intent.owner().anchor().equals(state.journalGrant())
                || !intent.owner().anchor().executionId().equals(session.queryId())
                || !intent.scope().tenant().equals(session.tenantId())
                || !intent.scope().principal().equals(session.userIdentity().principal())
                || !intent.sources().equals(List.of(source)) || !refresh.sourceHeads().equals(List.of(head))) {
            throw new SecurityException("Private writer source differs from its frozen refresh");
        }
    }

    @Override
    public SelectedSplit prepareSelected(SplitSourceDescriptor source, QuerySession session) {
        return prepareSelected(source, session,Optional.empty());
    }

    @Override
    public SelectedSplit prepareSelected(SplitSourceDescriptor source, QuerySession session,
            Optional<org.pangrova.planner.analysis.ScanPredicates> predicates) {
        return prepareSelected(source,session,predicates, Optional.empty(), false);
    }

    @Override
    public SelectedSplit prepareExchange(SplitSourceDescriptor source, QuerySession session,
            Optional<org.pangrova.planner.analysis.ScanPredicates> predicates) {
        return prepareSelected(source, session, predicates, Optional.empty(), true);
    }

    @Override
    public SelectedSplit prepareRemoteExchange(SplitSourceDescriptor source, QuerySession session,
            Optional<org.pangrova.planner.analysis.ScanPredicates> predicates, ExchangeStage producer) {
        return prepareSelected(source, session, predicates, Optional.empty(), true, Optional.of(producer));
    }

    @Override public SelectedSplit preparePaimonDelete(SplitSourceDescriptor source,QuerySession session) {
        var selected=source.relationAuthority().selected().orElseThrow();
        var owner=session.queryAuthority().orElseThrow();
        var writer=org.pangrova.connector.api.metadata.ConnectorMetadataScope.require(owner)
                .begunMetadata(selected.name().catalog()).filter(MetaPaimonInsert.class::isInstance)
                .map(MetaPaimonInsert.class::cast).orElseThrow();
        var mutation=writer.mutation().orElseThrow();
        if (mutation.owner()!=owner || mutation.admission()!=session.sqlSessionAdmission().orElseThrow()
                || !java.util.Set.of("DELETE","MERGE").contains(mutation.policy().actions().statementMode())
                || !selected.name().equals(mutation.policy().target()) || selected.snapshot()!=mutation.pin().request().snapshot()
                || !selected.identity().formatTableUuid().equals(mutation.pin().request().uuid().toString())
                || !selected.identity().format().equals("PAIMON")) throw new SecurityException("Changed fixed-PK DELETE owner");
        return prepareSelected(source,session,Optional.empty(),Optional.of(writer), false);
    }

    private SelectedSplit prepareSelected(SplitSourceDescriptor source,QuerySession session,
            Optional<org.pangrova.planner.analysis.ScanPredicates> predicates,Optional<MetaPaimonInsert> mutationWriter, boolean exchange) {
        return prepareSelected(source, session, predicates, mutationWriter, exchange, Optional.empty());
    }

    private SelectedSplit prepareSelected(SplitSourceDescriptor source, QuerySession session,
            Optional<org.pangrova.planner.analysis.ScanPredicates> predicates,
            Optional<MetaPaimonInsert> mutationWriter, boolean exchange, Optional<ExchangeStage> producer) {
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
            if (selected.queryPin().orElse(null) instanceof MetaOrdinaryDatasetSnapshots.Pin pin) {
                if (predicates.isPresent() || session.stageImportWrite().isPresent() || session.internalMaterializationExecution() || MetaQualityRead.current(state, states).isPresent()
                        || !pin.queryId().equals(session.queryId())) throw new SecurityException("Changed ordinary Dataset scan purpose");
                var fence=session.snapshotReadFence().orElseThrow();
                String table=PlanningSnapshotSelectors.tableKey(selected.name().catalog(),selected.name().schema(),selected.name().table());
                if (fence.sourceCount()!=1 || !fence.source().equals(table) || fence.snapshot()!=selected.snapshot()
                        || !fence.sourceIdentity().equals(java.util.HexFormat.of().formatHex(pin.originalRead().toByteArray()))
                        || !fence.catalogSha256().equals(java.util.HexFormat.of().formatHex(pin.catalogDigest().toByteArray()))
                        || !session.sourceSnapshots().equals(Map.of(table,selected.snapshot())))
                    throw new SecurityException("Changed original Dataset projection, catalog, or source fence");
                var checked=iceberg.prepareDataset(source,session,nativeMembership);
                // This original F39 SQL qualification has one immutable output file, not an arbitrary range or join.
                if (checked.splits().size()!=1) throw new SecurityException("Dataset scan requires its original one-file SDK plan");
                return new SelectedSplit(checked.splits(),raw->{
                    if(states.apply(session.queryId())!=state || owner.isClosed() || raw.length==0)
                        throw new SecurityException("Retired Dataset source owner");
                    state.bindSelectedReadPlan(owner,new MetaOrdinaryDatasetScan(selected,checked.target(),
                            checked.input(),pin,Sha256Digests.sha256Hex(raw),checked.splits().get(0).data(),fence.planSha256(),
                            () -> MetaTableReadAuthorization.load(selected,catalogs.read(selected.tenant(),selected.principal())).input()));
                });
            }
            var manual = MetaQualityRead.current(state, states);
            var qualityLance=catalogs.protectedLance().filter(role->role.quality.owns(selected));
            if(qualityLance.isPresent()){
                var proof=manual.orElseThrow(()->new SecurityException("Quality Lance read has no original borrowed owner"));
                var access=catalogs.read(selected.tenant(),selected.principal());
                var candidates=qualityLance.orElseThrow().quality.require(access,selected).splits();
                return new SelectedSplit(candidates.stream().map(f->new QuerySplit(f,List.of())).toList(),raw->{
                    if(states.apply(session.queryId())!=state || owner.isClosed() || raw.length==0
                            || !MetaQualityRead.current(state,states).orElseThrow().equals(proof))
                        throw new SecurityException("Original Lance quality child lost its plan");
                    state.bindSelectedReadPlan(owner,new MetaQualityLanceEvidence(catalogs,selected,candidates,Sha256Digests.sha256Hex(raw),proof));
                });
            }
            var ordinaryLance=catalogs.protectedLance().filter(role->role.ordinary.owns(selected));
            if(ordinaryLance.isPresent()) {
                String key=PlanningSnapshotSelectors.tableKey(selected.name().catalog(),selected.name().schema(),selected.name().table());
                if(manual.isPresent() || source.stableRowId() || source.constraint()==org.pangrova.connector.api.metadata.Constraint.NONE
                        || !source.tableColumns().equals(source.readBinding().orElseThrow().declaration().requireExactDeclaration().columns())
                        || !session.sourceSnapshots().isEmpty() && !session.sourceSnapshots().equals(Map.of(key,selected.snapshot())))
                    throw new SecurityException("Ordinary SQL source differs from the original session selection");
                var access=catalogs.read(selected.tenant(),selected.principal());
                var candidates=ordinaryLance.orElseThrow().ordinary.require(access,selected).splits();
                // Weight is a scheduling estimate, not a fabricated physical partition/row count.
                return new SelectedSplit(candidates.stream().map(f->new QuerySplit(f,List.of())).toList(),raw->{
                    if(states.apply(session.queryId())!=state || owner.isClosed() || raw.length==0)
                        throw new SecurityException("Ordinary Lance plan lost the original query");
                    state.bindSelectedReadPlan(owner,new MetaOrdinaryLanceEvidence(catalogs,selected,candidates,
                            Sha256Digests.sha256Hex(raw),revision));
                });
            }
            var protectedLance=catalogs.protectedLance().filter(role->role.owns(selected));
            if(protectedLance.isPresent()) {
                String key=PlanningSnapshotSelectors.tableKey(selected.name().catalog(),selected.name().schema(),selected.name().table());
                if(manual.isPresent() || !session.sourceSnapshots().isEmpty() && !session.sourceSnapshots().equals(Map.of(key,selected.snapshot())))
                    throw new SecurityException("Protected SQL source differs from the original session selection");
                var access=catalogs.read(selected.tenant(),selected.principal());
                var candidates=protectedLance.orElseThrow().splits(access,selected);
                // Weight is a scheduling estimate, not a fabricated physical partition/row count.
                return new SelectedSplit(candidates.stream().map(f->new QuerySplit(f,List.of())).toList(),raw->{
                    if(states.apply(session.queryId())!=state || owner.isClosed() || raw.length==0)
                        throw new SecurityException("Protected Lance plan lost the original query");
                    state.bindSelectedReadPlan(owner,new MetaProtectedLanceEvidence(catalogs,selected,candidates,
                            Sha256Digests.sha256Hex(raw),revision));
                });
            }
            var counted = requireSelection(session.sourceSnapshots(), selected.name(), selected.snapshot(),
                    manual.map(plan -> plan.request()));
            if(selected.queryPin().orElse(null) instanceof MetaMaterializationIntervalPlanning.BaseContext)
                throw new SecurityException("Interval base cannot authorize ordinary SELECT");
            if (selected.queryPin().orElse(null) instanceof MetaMaterializationNativeRead.Context context) {
                if(context.request.dependency().isPresent())throw new SecurityException("A private writer dependency is not an ordinary SELECT");
                if (!context.queryId().equals(session.queryId()) || manual.isPresent() || counted.isPresent()
                        || source.stableRowId()
                        || source.constraint() == org.pangrova.connector.api.metadata.Constraint.NONE
                        || !source.tableColumns().equals(source.readBinding().orElseThrow()
                                .declaration().requireExactDeclaration().columns())) {
                    throw new SecurityException("Changed original private materialization stage");
                }
                var prepared = context.plan(selected, nativeMembership.orElseThrow(
                        () -> new SecurityException("Missing qualified read-only native proof archive")));
                if (prepared.splits().isEmpty()) {
                    // Preserve the live generation pin and independently proven
                    // zero-file SDK closure. No Worker scan permit is issued.
                    return SelectedSplit.empty(raw->{
                        if(states.apply(session.queryId())!=state || owner.isClosed() || raw.length==0) {
                            throw new SecurityException("Empty generation lost its original reader pin");
                        }
                        context.reselect();
                    });
                }
                return new SelectedSplit(prepared.splits(), raw -> {
                    if (states.apply(session.queryId()) != state || owner.isClosed() || raw.length == 0) {
                        throw new SecurityException("Private materialization lost its original query");
                    }
                    state.bindSelectedReadPlan(owner, new MetaMaterializationReadEvidence(prepared,
                            Sha256Digests.sha256Hex(raw)));
                });
            }
            if (org.pangrova.connector.api.enums.ConnectorFormat.PAIMON.formatName()
                    .equals(selected.identity().format())) {
                var binding = source.readBinding().orElseThrow();
                if (manual.isPresent() || counted.isPresent() || source.stableRowId()
                        || source.constraint() == org.pangrova.connector.api.metadata.Constraint.NONE
                        || mutationWriter.isEmpty() && !source.constraint().getDomains().isEmpty()
                        || !source.tableColumns().equals(binding.declaration().requireExactDeclaration().columns())) {
                    throw new SecurityException("Paimon requires its complete selected foreground read");
                }
                var access = catalogs.read(selected.tenant(), selected.principal());
                var paimon=catalogs.paimon().orElseThrow();
                paimon.requireOwner(access, selected, owner);
                if(paimon.qualityPin(access,selected).isPresent()!=manual.isPresent()) {
                    throw new SecurityException("Changed exact Paimon quality purpose");
                }
                var originals = catalogs.paimon().orElseThrow().prepare(catalogs, access,
                        new org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection(binding, selected));
                var roster = new java.util.ArrayList<MetaPaimonReadEvidence.Member>(originals.size());
                var prepared = new java.util.ArrayList<QuerySplit>(originals.size());
                for (var original : originals) {
                    var split = original.submissionSplit();
                    var ordinals=original.candidate().ordinals().stream().map(Math::toIntExact).toList();
                    roster.add(new MetaPaimonReadEvidence.Member(split,ordinals));
                    var bytes=original.members().stream().mapToLong(item->item.bytes()).reduce(0,Math::addExact);
                    prepared.add(QuerySplit.fromScanMetadata(split,original.members().stream().map(item->item.uri()).toList(),
                            bytes,split.getFileDetail().getPhysicalFileScan().getPhysicalRows()));
                }
                var issued = List.copyOf(roster);
                return new SelectedSplit(prepared, raw -> {
                    if (states.apply(session.queryId()) != state || owner.isClosed() || raw.length == 0) {
                        throw new SecurityException("Paimon stage lost its issuing query");
                    }
                    mutationWriter.ifPresent(writer->writer.confirmDeletePlan(com.google.protobuf.ByteString.copyFrom(raw),false));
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
            if (manual.isEmpty() && counted.isEmpty()) {
                var original = MetaNativeAnnStage.select(state.getSql(), source, iceberg);
                if (original.isPresent()) {
                    var stage=original.orElseThrow();
                    return new SelectedSplit(stage.splits(), raw -> {
                        if (states.apply(session.queryId())!=state || owner.isClosed() || raw.length==0)
                            throw new SecurityException("Native ANN stage lost its original query");
                        state.bindSelectedReadPlan(owner,new MetaNativeAnnStage.Evidence(stage,Sha256Digests.sha256Hex(raw),revision));
                    });
                }
            }
            if (manual.isEmpty() && counted.isEmpty() && predicates.isPresent()
                    && predicates.orElseThrow().table().equals(selected.name())) {
                var projected=MetaProjectedPredicate.select(state.getSql(),predicates.orElseThrow());
                if(projected.isPresent()){
                    var stage=MetaProjectedStage.prepare(state.getSql(),projected.orElseThrow(),source,iceberg);
                    return new SelectedSplit(stage.splits(),raw->{
                        if(states.apply(session.queryId())!=state || owner.isClosed() || raw.length==0)
                            throw new SecurityException("Lost original projected scan");
                        state.bindSelectedReadPlan(owner,new MetaProjectedStage.Evidence(stage,Sha256Digests.sha256Hex(raw),revision));
                    });
                }
            }
            var predicate = manual.isEmpty() && counted.isEmpty() ? predicates.filter(p->p.table().equals(selected.name()))
                    .flatMap(p->MetaScalarSelection.predicate(state.getSql(),p)):Optional.<org.pangrova.connector.api.index.predicate.EqualTo>empty();
            if (exchange && manual.isEmpty() && counted.isEmpty() && predicate.isEmpty()) {
                var stage = iceberg.prepareExchange(source, session, nativeMembership);
                return new SelectedSplit(stage.splits(), bytes -> {
                    if (states.apply(session.queryId()) != state || owner.isClosed() || bytes.length == 0) {
                        throw new SecurityException("Lost original exchange query");
                    }
                    if (stage.input().nativeEvidence().isEmpty()) {
                        if (producer.isPresent() && producer.orElseThrow().dependencies().values().stream()
                                .filter(List::isEmpty).count() != 1) {
                            throw new SecurityException("Multiple exchange roots require independent native rosters");
                        }
                        if (stage.splits().size() != 1) throw new SecurityException("Invalid signed exchange source");
                        state.bindSelectedReadPlan(owner, new MetaIcebergReadEvidence(selected, stage.target(), stage.input(),
                                Sha256Digests.sha256Hex(bytes), stage.splits().get(0).data(), revision, Optional.empty()));
                        return;
                    }
                    var evidence = new MetaShuffleReadEvidence(selected, stage.target(), stage.input(),
                            Sha256Digests.sha256Hex(bytes), stage.splits().stream().map(QuerySplit::data).toList(), revision);
                    state.bindSelectedReadPlan(owner, producer.isPresent()
                            ? MetaShuffleReadSet.producer(producer.orElseThrow(), evidence) : evidence);
                });
            }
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
