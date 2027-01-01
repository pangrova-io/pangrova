package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.List;
import java.util.Optional;

/**
 * SDK-derived whole-file inputs to the live physical ANN stage. Enumeration is not an index grant:
 * each actual Worker task must still have a published, held index and the independent signed
 * partition approval matching this plan.
 */
record MetaNativeAnnStage(
        SelectedTableRead selected,
        IcebergInputReader.Target target,
        IcebergInputReader.Input input,
        List<QuerySplit> splits,
        String sql,
        CoordinatorMetaCatalogAuthority catalogs,
        List<IndexAuthorityClient.Row> declarations) {
    MetaNativeAnnStage {
        splits = List.copyOf(splits);
        declarations = List.copyOf(declarations);
    }

    record Evidence(
            MetaNativeAnnStage stage,
            String planSha256,
            Optional<org.pangrova.query.api.session.SqlSessionState.Selection> session)
            implements QueryStateMachine.SelectedReadPlan {
        Evidence {
            Sha256Digests.requireSha256(planSha256, "Native ANN plan");
        }

        @Override
        public SelectedTableRead selection(){return stage.selected();}

        boolean issued(DataSplit split) {
            return stage.splits().stream().filter(s -> s.data().equals(split)).count() == 1;
        }
    }

    static Optional<MetaNativeAnnStage> select(
            String sql, SplitSourceDescriptor source, MetaIcebergStageSplits services) {
        var selected = source.relationAuthority().selected().orElseThrow();
        var bound = source.readBinding().orElseThrow();
        String table = selected.name().toString();
        if (sql == null
                || sql.length() > 16384
                || source.stableRowId()
                || source.constraint() == Constraint.NONE
                || !source.constraint().getDomains().isEmpty()
                || !source.tableColumns()
                        .equals(bound.declaration().requireExactDeclaration().columns())
                || bound.snapshotId().orElseThrow() != selected.snapshot()
                || !selected.identity()
                        .equals(bound.schemaIdentity().orElseThrow().tableIdentity()))
            return Optional.empty();
        if (bound.schemaIdentity().orElseThrow().fields().stream()
                .noneMatch(f -> MetaNativeIndexReads.supported(sql, table, f.name()) || MetaNativeTextQuery.accepts(sql,table,f.name())))
            return Optional.empty();
        var access = services.catalogs().read(selected.tenant(), selected.principal());
        var checked = MetaTableReadAuthorization.load(selected, access, Optional.empty());
        var t = checked.target();
        var input = checked.input();
        var scope =
                new IndexAuthorityClient.Scope(
                        t.tenant(),
                        t.principal(),
                        t.authorizationRevision(),
                        t.catalog(),
                        t.incarnation(),
                        t.catalogRevision(),
                        t.schema(),
                        t.table());
        if (!(access.runtime().indexAuthority().read(scope, access.deadline(), access.workflow())
                        instanceof IndexAuthorityClient.Directory dir)
                || !dir.tableUuid().equals(input.uuid())) return Optional.empty();
        var rows =
                dir.rows().stream()
                        .filter(
                                row ->
                                        (row.definition().type() == 11 || row.definition().type()==2)
                                                && row.definition()
                                                        .snapshot()
                                                        .equals(input.snapshot())
                                                && row.definition().columns().size() == 1
                                                && MetaNativeIndexReads.fits(
                                                        row.definition().type(),sql,
                                                        table,
                                                        row.definition().columns().get(0)))
                        .toList();
        if (rows.isEmpty()) return Optional.empty();
        var catalog =
                services.projection()
                        .getCatalogDescriptor(t.catalog())
                        .filter(checked.catalog()::matches)
                        .filter(MetaCatalogDeploymentProjection::managedIceberg)
                        .orElseThrow();
        var actual =
                MetaScalarOriginal.select(
                                access,
                                dir,
                                catalog,
                                selected.name(),
                                services.secrets(),
                                bound,
                                input)
                        .orElseThrow();
        boolean generated = rows.stream().anyMatch(r -> r.definition().type() == 11
                && org.pangrova.coordinator.indexing.IndexAwareSplitFetcher.generatedVectorTarget(
                        bound, r.definition().columns().get(0)));
        var deployment = org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(catalog);
        var splits =
                actual.sources().entrySet().stream()
                        .sorted(java.util.Map.Entry.comparingByKey())
                        .map(
                                entry -> {
                                    var original = entry.getValue().split();
                                    var split = CanonicalConnectorSplit.from(original);
                                    var data = actual.data().get(entry.getKey());
                                    if (!data.revision()
                                                    .equals(ExactSourceReadContract.require(split))
                                            || split.getStartOffset() != 0
                                            || split.getLength() != data.revision().sizeBytes()
                                            || !split.getSourceId().equals(table)
                                            || !split.getSourceSnapshot()
                                                    .equals(Long.toString(selected.snapshot())))
                                        throw new SecurityException("Foreign native ANN input");
                                    if (generated && split.hasCatalog() && !deployment.equals(split.getCatalog())) {
                                        throw new SecurityException("Generated ANN source deployment changed");
                                    }
                                    return QuerySplit.fromScanMetadata(
                                            generated ? split.toBuilder().setCatalog(deployment).build() : split,
                                            List.of(data.uri()),
                                            original.estimatedScanBytes(),
                                            original.estimatedScanRows());
                                })
                        .toList();
        if (splits.isEmpty()
                || splits.stream().map(q -> q.data().getDataObjectId()).distinct().count()
                        != splits.size())
            throw new SecurityException("Incomplete original Native ANN SDK roster");
        access.requireLive();
        return Optional.of(
                new MetaNativeAnnStage(selected, t, input, splits, sql, services.catalogs(), rows));
    }
}
