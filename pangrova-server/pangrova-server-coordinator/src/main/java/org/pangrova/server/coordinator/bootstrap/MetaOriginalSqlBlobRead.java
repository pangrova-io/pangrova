package org.pangrova.server.coordinator.bootstrap;

import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.task.CallProcedureTask;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.JoinedBlobWindow;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentReadSnapshot;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

/** JDBC and HTTP both enter here through the admitted SQL CALL. There is no connector pin fallback for a managed source. */
record MetaOriginalSqlBlobRead(CoordinatorMetaCatalogAuthority catalogs,MetaCatalogDeploymentProjection projection,
        Supplier<MetaBlobGenesis> controls,Optional<Path> plugins) implements CallProcedureTask.ManagedBlobRead {
    @Override public Optional<JoinedBlobWindow> read(QualifiedTableName table,long version,BlobWindow window,
            StatementExecutionContext context,ConnectorSession connector,QueryDispatcher dispatcher) {
        return open(table,version,window,context,connector,dispatcher).map(held->held.read(window));
    }

    record Held(org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.OriginalExtentReader reader,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot snapshot,int field,org.pangrova.metastore.client.LanceBlobReaderClient.Pin pin,Runnable current) {
        JoinedBlobWindow read(BlobWindow window) {
            current.run();var page=reader.window(window);current.run();
            return window.response(HexFormat.of().formatHex(snapshot.manifestSha256()),page);
        }
    }

    record Selected(org.pangrova.connector.api.metadata.AcceptedSourceSnapshot snapshot, int field,
            org.pangrova.metastore.client.LanceBlobReaderClient.Pin pin, Runnable current, Supplier<Held> reader) {}

    Optional<Held> open(QualifiedTableName table,long version,BlobWindow window,StatementExecutionContext context,
            ConnectorSession connector,QueryDispatcher dispatcher) {
        return select(table,version,window,context,connector,dispatcher).map(s -> s.reader().get());
    }

    Optional<Selected> select(QualifiedTableName table,long version,BlobWindow window,StatementExecutionContext context,
            ConnectorSession connector,QueryDispatcher dispatcher) {
        var sql=context.session();var original=context.stateMachine();var user=sql.userIdentity();
        var access=catalogs.read(sql.tenantId(),user.principal());
        var catalog=access.catalog(table.catalog()).orElseThrow(MetaOriginalSqlBlobRead::denied);
        projection.requireCurrent(access.tenant(),List.of(catalog));
        var descriptor=projection.getCatalogDescriptor(table.catalog()).filter(catalog::matches)
                .orElseThrow(MetaOriginalSqlBlobRead::denied);
        if(!"lance".equals(descriptor.provider()) || !MetaCatalogDeploymentProjection.supportsNameListing(descriptor)
                || catalogs.externalLance().filter(role->role.role().inventory().table().equals(table)).isPresent())return Optional.empty();
        if(controls==null || !sql.queryAuthority().filter(q->q==original.connectorAuthority() && !q.isClosed()).isPresent()
                || !sql.queryId().equals(context.queryId()) || !original.isOwnedBy(user.principal()) || !original.hasJournalOwnership()
                || !access.canSelectTable(table.catalog(),table.schema(),table.table()) || !access.canAccessSchema(table.catalog(),table.schema()))
            throw denied();
        catalogs.requireSourceReference(user,sql.tenantId(),table.catalog(),table.schema(),table.table());
        var runtime=access.runtime();var actor=runtime.sourceActor(access.deadline());var api=runtime.sourcePublicationAuthority().lanceDeclarations();
        var name=new LanceDeclarationClient.Name(access.tenant(),access.principal(),access.revision(),table.catalog(),descriptor.incarnationId(),
                descriptor.revision(),table.schema(),table.table());
        var queued=original.journalEvent(QueryState.QUEUED,()->{throw denied();});
        var logical=api.logicalBlobField(actor,name,context.queryId(),original.journalAcceptanceSha256(queued),version,window.column(),access.deadline(),access.workflow());
        var claimed=MetaBlobQueryRead.acquire(access,descriptor,table,connector,original,logical.source(),version,logical.field(),1);
        var base=api.originalReader(actor,claimed.pin(),"","",Optional.empty(),Optional.empty(),access.deadline(),access.workflow()).creator();
        if(!base.uuid().equals(logical.source()) || base.version()!=version || base.blobParent().orElseThrow().field()!=logical.field()
                || !OrdinaryPublicationStorage.declarationScope(descriptor,base.uri()).equals(base.storageScope()))throw denied();
        var key=new SourceTableKey(access.tenant(),new SchemaTableName(table.schema(),table.table()));
        Function<LanceDeclarationClient.Observed,ExtentReadSnapshot> reopen=row->MetaLanceCreation.installed(plugins,format->{
            if(!row.uuid().equals(base.uuid()) || !row.schema().equals(base.schema()) || !row.document().equals(base.document())
                    || !row.storageScope().equals(base.storageScope()) || row.generation()!=base.generation()
                    || !row.uri().equals(base.uri()) || !row.physicalId().equals(base.physicalId()))throw denied();
            var state=format.project(table.catalog(),MetaLanceInsert.declaration(key,row),row.version(),row.rows());
            return MetaBlobParent.from(descriptor,state,row).held(state);
        });
        var held=reopen.apply(base);var snapshot=held.snapshot();
        var policy=MetaLanceCreation.installed(plugins,format->format.originalBlobSelection(table.catalog(),snapshot.table(),
                snapshot.reference(),window.column(),window.rowId()));
        dispatcher.authorizeBlobRead(sql,table,policy,version,window.column());
        Runnable current=()->{projection.requireCurrent(access.tenant(),List.of(catalog));claimed.local().run();};
        current.run();
        OriginalSqlBlobQualificationObservation.acquired(claimed.pin(),snapshot.reference());
        return Optional.of(new Selected(snapshot.reference(),logical.field(),claimed.pin(),current,()->{
            current.run();var enrolled=controls.get();
            var reader=MetaBlobQueryRead.openHeld(access,descriptor,table,connector,original,claimed,base,1,
                    enrolled.sourceFrames().get(),reopen,enrolled);
            current.run();return new Held(reader,snapshot.reference(),logical.field(),claimed.pin(),current);
        }));
    }
    record ReleaseKey(org.pangrova.metastore.client.LanceBlobReaderClient.Pin pin,String physical,String uri,String fingerprint) {}
    Optional<LanceDeclarationClient.ReleasedInput> release(Held held) {
        var src=held.snapshot();
        return release(new ReleaseKey(held.pin(),src.tableId(),src.datasetUri(),src.membershipId()));
    }
    Optional<LanceDeclarationClient.ReleasedInput> release(ReleaseKey original) {
        var q=original.pin().request();var access=catalogs.read(q.tenant(),q.actor());var runtime=access.runtime();
        var descriptor=projection.getCatalogDescriptor(q.catalog()).orElseThrow(MetaOriginalSqlBlobRead::denied);
        if(!descriptor.incarnationId().equals(q.incarnation()) || descriptor.revision()!=q.catalogRevision()
                || !access.canSelectTable(q.catalog(),q.schema(),q.table()))throw denied();
        var issuer=runtime.sourceActor(access.deadline());
        var name=new LanceDeclarationClient.Name(q.tenant(),q.actor(),access.revision(),q.catalog(),q.incarnation(),q.catalogRevision(),q.schema(),q.table());
        return runtime.sourcePublicationAuthority().lanceDeclarations().releasedBlob(issuer,name,original.pin(),original.physical(),original.uri(),
                original.fingerprint(),access.deadline(),access.workflow());
    }
    private static SecurityException denied(){return new SecurityException("Missing original SQL, current SELECT or exact managed Blob identity");}
}
