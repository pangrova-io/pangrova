package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.coordinator.indexing.PhysicalIndexColumnAuthority;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.evaluation.IndexEvalHint;
import org.pangrova.indexing.api.evaluation.SplitIndexEvalResult;
import org.pangrova.indexing.pruning.IndexPredicateAnalyzer;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectScope;
import org.pangrova.persistence.indexing.api.metadata.IndexFileSelection;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.protocol.index.IndexEvalHintProtoCodec;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** All files from one genuine positive SDK snapshot, and optionally one complete original index epoch. */
record MetaProjectedStage(SelectedTableRead selected, IcebergInputReader.Target target,
        IcebergInputReader.Input input, MetaProjectedPredicate query, String sql, List<QuerySplit> splits,
        Optional<IndexAuthorityClient.Row> index) {
    MetaProjectedStage { splits=List.copyOf(splits); }

    record Evidence(MetaProjectedStage stage,String planSha256,
            Optional<org.pangrova.query.api.session.SqlSessionState.Selection> session)
            implements QueryStateMachine.SelectedReadPlan {
        Evidence { org.pangrova.common.crypto.Sha256Digests.requireSha256(planSha256,"Projected plan"); }
        @Override public SelectedTableRead selection(){return stage.selected();}
    }

    static MetaProjectedStage prepare(String sql,MetaProjectedPredicate query,SplitSourceDescriptor source,
            MetaIcebergStageSplits services) {
        var selected=source.relationAuthority().selected().orElseThrow();
        var bound=source.readBinding().orElseThrow();
        if (source.stableRowId() || source.constraint()==Constraint.NONE
                || source.constraint().getDomains().keySet().stream().anyMatch(k->!query.columns().contains(k.columnName()))
                || !source.tableColumns().equals(bound.declaration().requireExactDeclaration().columns())
                || bound.snapshotId().orElseThrow()!=selected.snapshot()
                || !selected.identity().equals(bound.schemaIdentity().orElseThrow().tableIdentity())) throw denied();
        var access=services.catalogs().read(selected.tenant(),selected.principal());
        var checked=MetaTableReadAuthorization.load(selected,access,Optional.empty());
        var t=checked.target();var input=checked.input();
        var scope=new IndexAuthorityClient.Scope(t.tenant(),t.principal(),t.authorizationRevision(),t.catalog(),
                t.incarnation(),t.catalogRevision(),t.schema(),t.table());
        // A negative read is an authenticated directory with no matching active row, never an RPC refusal.
        if (!(access.runtime().indexAuthority().read(scope,access.deadline(),access.workflow())
                instanceof IndexAuthorityClient.Directory dir) || !dir.tableUuid().equals(input.uuid())) throw denied();
        var catalog=services.projection().getCatalogDescriptor(t.catalog()).filter(checked.catalog()::matches)
                .filter(MetaCatalogDeploymentProjection::managedIceberg).orElseThrow(MetaProjectedStage::denied);
        var original=MetaScalarOriginal.select(access,dir,catalog,selected.name(),services.secrets(),bound,input)
                .orElseThrow(MetaProjectedStage::denied);
        var fields=bound.schemaIdentity().orElseThrow().fields();
        var rows=dir.rows().stream().filter(r->r.activeRevision().isPresent()
                && r.definition().snapshot().equals(input.snapshot()) && r.definition().columns().equals(query.columns())
                && r.definition().type()==(query.spatial()?9:3)).sorted(java.util.Comparator.comparing(
                        IndexAuthorityClient.Row::id)).toList();
        var active=rows.stream().findFirst();
        var publication=active.map(r->new MetaScalarIndex(access.runtime()).readActive(dir,r,access.deadline(),access.workflow()));
        var eligible=publication.map(p->{
            var desc=p.descriptor();var row=active.orElseThrow();
            if (!PhysicalIndexColumnAuthority.supports(bound,desc.columnNames())
                    || !IndexSchemaFingerprint.of(desc.columnNames(),fields).equals(desc.sourceSchemaFingerprint())
                    || !p.manifest().scalarSourceAuthority().orElseThrow().ownerIdentity()
                        .equals(bound.physicalOwner().orElseThrow().identity())
                    || !p.files().keySet().equals(original.sources().keySet())
                    || p.manifest().publicationEpoch()!=row.activeRevision().orElseThrow()) throw denied();
            var matches=new IndexPredicateAnalyzer().analyze(query.predicates(),List.of(desc));
            if (matches.size()!=1) throw denied();
            return matches.get(0).predicate();
        });
        var roster=original.sources().entrySet().stream().sorted(Map.Entry.comparingByKey()).map(e->{
            var file=e.getValue();var sourceSplit=file.split();var base=CanonicalConnectorSplit.from(sourceSplit);
            var data=original.data().get(e.getKey());
            if (!data.revision().equals(ExactSourceReadContract.require(base)) || base.getStartOffset()!=0
                    || base.getLength()!=data.revision().sizeBytes() || !base.getOpaqueLocation().equals(data.uri())
                    || !base.getSourceId().equals(selected.name().toString()) || base.getFileDetail().getIndexEvalHintsCount()!=0
                    || !base.getSourceSnapshot().equals(Long.toString(selected.snapshot()))) throw denied();
            DataSplit result=base;
            if (publication.isPresent()) {
                var p=publication.orElseThrow(); var desc=p.descriptor();var row=active.orElseThrow();
                var mapping=p.select(new IndexFileSelection(row.generation(),base.getSourceSnapshot(),bound.sourceIdentity(),
                        desc.indexType(),Optional.of(new ObjectScope(t.tenant(),t.catalog(),t.schema(),t.incarnation(),
                                t.catalogRevision()))),data.uri()).orElseThrow(MetaProjectedStage::denied);
                var revision=mapping.originalRevision().orElseThrow(MetaProjectedStage::denied);
                if (mapping.rowCount()!=file.file().rowCount() || revision.provider()!=data.revision().provider()
                        || !revision.matchesLocation(mapping.indexFilePath(),mapping.indexSizeBytes())) throw denied();
                var hint=new IndexEvalHint(desc.indexId(),desc.indexType(),eligible.orElseThrow(),mapping.indexFilePath(),
                        row.generation(),mapping.indexSizeBytes(),mapping.checksum(),Optional.of(revision),t.incarnation(),
                        t.catalogRevision());
                result=IndexEvalHintProtoCodec.withHints(base,new SplitIndexEvalResult(Map.of(),Map.of(data.uri(),List.of(hint))));
            }
            return QuerySplit.fromScanMetadata(result,List.of(data.uri()),sourceSplit.estimatedScanBytes(),sourceSplit.estimatedScanRows());
        }).toList();
        if(roster.isEmpty() || roster.stream().map(s->s.data().getDataObjectId()).distinct().count()!=roster.size()) throw denied();
        access.requireLive();
        return new MetaProjectedStage(selected,t,input,query,sql,roster,active);
    }
    private static SecurityException denied(){return new SecurityException("Unproved projected source or original index epoch");}
}
