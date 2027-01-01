package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.parser.api.ast.statement.ShowClusteringStatusStatement;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.types.value.TypedRow;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.function.Supplier;

/** Statement-scoped SHOW for one exact managed Iceberg source. No live catalog or legacy table store. */
record MetaClusteringStatusTask(CoordinatorMetaCatalogAuthority authority, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, Optional<MetaIcebergNativeMembership> archive)
        implements MetadataTask<ShowClusteringStatusStatement> {
    @Override public StatementResult execute(ShowClusteringStatusStatement statement, StatementExecutionContext context) {
        var table=SessionTableNames.resolveTableRef(statement.tableName().parts(),context.session());
        MetaTableLifecycle.requireForeground(context,table);
        try(var operation=context.stateMachine().connectorAuthority().enterOperation()) {
            CoordinatorMetaSqlSessionAdmission.requireOriginal(statement,context);
            var access=authority.read(context.session().tenantId(),context.session().userIdentity().principal());
            if(!access.canSelectTable(table.catalog(),table.schema(),table.table()))throw denied();
            var catalog=access.catalog(table.catalog()).orElseThrow(MetaClusteringStatusTask::denied);
            projection.requireCurrent(access.tenant(),List.of(catalog));
            var descriptor=projection.getCatalogDescriptor(table.catalog()).filter(catalog::matches)
                    .filter(MetaCatalogDeploymentProjection::managedIceberg).orElseThrow(MetaClusteringStatusTask::denied);
            var target=new IcebergInputReader.Target(access.tenant(),access.principal(),access.revision(),catalog.name(),
                    catalog.incarnationId(),catalog.revision(),table.schema(),table.table());
            Supplier<IcebergInputReader.Input> reselect=()->{
                access.requireLive();
                projection.requireCurrent(access.tenant(),List.of(catalog));
                var value=access.runtime().managedIcebergCatalogAuthority().inputs().read(target,Optional.empty(),
                        Optional.empty(),Optional.empty(),access.deadline(),access.workflow());
                if(!(value instanceof IcebergInputReader.Input original)||original.snapshot().snapshotId()<=0
                        ||original.nativeEvidence().isEmpty()||original.columns().isEmpty()||original.rowFilter().isPresent()
                        ||original.columns().stream().anyMatch(c->!c.readable()||c.requiresMask()))throw denied();
                return original;
            };
            var original=reselect.get();var evidence=original.nativeEvidence().orElseThrow();
            var proof=archive.orElseThrow(MetaClusteringStatusTask::denied);
            var source=MetaIcebergOriginals.open(descriptor.properties(),secrets,access,original);
            var primary=source.primary();var root=original.table().location();
            String scheme=original.metadata().provider().name().toLowerCase(Locale.ROOT);
            var members=new ManagedIcebergDeclaration.NativeReadMembers(){
                @Override public long memberCount(){return evidence.originalMemberCount();}
                @Override public MetadataReceipt member(String uri)throws IOException{
                    var leaf=proof.find(original,uri,reselect,access.workflow()).orElseThrow(MetaClusteringStatusTask::denied);
                    String actual=StorageObjectScope.object(scheme,root,leaf.uri());
                    if(!actual.equals(uri)||!leaf.namespaceId().equals(original.metadata().scopeSha256()))throw denied();
                    return new MetadataReceipt(actual,new ExactObjectRevision(original.metadata().provider(),leaf.namespaceId(),
                            StorageObjectScope.canonical(scheme,actual).getRawPath().substring(1),leaf.version(),leaf.bytes()),leaf.sha256());
                }
                @Override public MetadataObject metadata(MetadataReceipt receipt,long budget)throws IOException{
                    if(receipt.revision().sizeBytes()>budget)throw denied();
                    if(!member(receipt.uri()).equals(receipt))throw denied();
                    return source.read(List.of(receipt)).get(0);
                }
            };
            var status=MetaIcebergOriginals.decoder().clusteringStatus(original.uuid(),root,original.snapshot().snapshotId(),primary,members);
            var last=new MetaTableMaintenanceStore(access.runtime()).findLatestRun(original.uuid(),MaintenanceOperation.RECLUSTER);
            var current=reselect.get();
            if(!original.uuid().equals(current.uuid())||!original.snapshot().equals(current.snapshot())
                    ||!original.metadata().equals(current.metadata())||!original.metadataSha256().equals(current.metadataSha256())
                    ||!original.membershipSha256().equals(current.membershipSha256())||!original.nativeEvidence().equals(current.nativeEvidence())
                    ||!original.columns().equals(current.columns()))throw denied();
            access.requireLive();
            boolean running=last.filter(run->run.state()==MaintenanceRunState.RUNNING).isPresent();
            String state=running?"RECLUSTERING":status.mode()==null?"NONE":status.clusteredFiles()==0?"PENDING":
                    status.clusteredFiles()==status.totalFiles()?"CLUSTERED":"STALE";
            double ratio=status.totalFiles()==0?0:status.clusteredFiles()*100d/status.totalFiles();
            return StatementResult.fromRows(List.of(TypedRow.builder().putString("table",table.toString())
                    .putString("mode",status.mode()==null?"NONE":status.mode().name())
                    .putString("columns",String.join(", ",status.columns()))
                    .putString("clustering_ratio",String.format(Locale.ROOT,"%.2f%%",ratio))
                    .putInt("total_files",status.totalFiles()).putInt("clustered_files",status.clusteredFiles())
                    .putString("state",state).putString("task_id",last.map(run->run.runId().toString()).orElse(""))
                    .putString("task_state",last.map(run->run.state().name()).orElse("")).build()),null,StatementCategory.CLUSTERING);
        }catch(IOException failure){throw new UncheckedIOException("Original Iceberg clustering proof unavailable",failure);}
    }
    private static SecurityException denied(){return new SecurityException("Original authorized managed Iceberg clustering status unavailable");}
}
