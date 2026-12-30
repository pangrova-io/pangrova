package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.connector.api.metadata.*;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.feature.TrainingDatasetReadService;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.LanceBlobReaderClient;
import org.pangrova.protocol.catalog.LanceDeclarationFormat;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentReadSnapshot;
import org.pangrova.protocol.meta.v1.LanceBlobReaderAncestor;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.secret.SecretResolver;
import java.nio.file.Path;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/** Verify the original Dataset row, its one current read lease, and the exact held Blob field at each Native I/O. */
record MetaDatasetBlobRead(CoordinatorMetaCatalogAuthority catalogs,Supplier<MetaBlobGenesis> deployment,
        SecretResolver secrets,Optional<Path> plugins) implements TrainingDatasetReadService.OriginalDatasetBlob {
    @Override public WorkerNativeDatasetControl.OriginalExtentReader open(QueryStateMachine state,ConnectorSession session,
            CatalogDescriptor descriptor,QualifiedTableName table,AcceptedSourceSnapshot selected,ReadRequest request,
            String column,java.util.OptionalInt field,NativeDatasetControlPlane.RetainedReadWorker worker,boolean preparing) {
        var owner=session.getQueryAuthority().orElseThrow();var grant=state.journalGrant();
        var tenant=request.key().id().tenantId();
        if (owner.isClosed() || state.connectorAuthority()!=owner || !state.hasJournalOwnership()
                || !owner.queryId().equals(request.readId()) || !state.isOwnedBy(request.principal())
                || !tenant.equals(state.getTenantId()) || !tenant.equals(selected.tenant()) || !session.getUser().equals(request.principal())
                || !grant.executionId().equals(request.readId()) || !grant.ownerId().equals(request.ownerId())
                || !grant.ownerIncarnation().equals(request.ownerIncarnation()) || grant.fencingToken()!=request.ownerFence()
                || !request.expiresAt().isAfter(java.time.Instant.now()) || !request.columns().equals(java.util.List.of(column))
                || !table.catalog().equals(descriptor.name()) || !selected.deployment().equals(descriptor.sourceDeclaration().deployment()))
            throw denied();
        var access=catalogs.read(tenant,request.principal());var runtime=access.runtime();
        var actor=runtime.sourceActor(access.deadline());var client=runtime.sourcePublicationAuthority().lanceDeclarations();
        var name=new LanceDeclarationClient.Name(tenant,request.principal(),access.revision(),descriptor.name(),
                descriptor.incarnationId(),descriptor.revision(),table.schema(),table.table());
        var uuid=LanceDeclarationClient.originalPhysicalUuid(tenant,descriptor.name(),descriptor.incarnationId(),
                selected.tableId(),selected.generation());
        var policy=deployment.get();
        var grantProof=new java.util.concurrent.atomic.AtomicReference<LanceBlobReaderClient.DatasetGrant>();
        var observedField=new java.util.concurrent.atomic.AtomicReference<>(field);
        MetaBlobOriginalReceipts.Select read=(version,ancestor,member)->{
            if(owner.isClosed() || state.connectorAuthority()!=owner || !state.hasJournalOwnership())throw denied();
            access.requireLive();MetaQueryOwner.from(runtime).requireOwner(grant,request.readId(),access.deadline());
            var row=runtime.sourcePublicationAuthority().trainingDatasets().findPhysical(MetaTrainingDatasets.wireKey(request.key()),
                    access.deadline(),access.workflow()).orElseThrow(MetaDatasetBlobRead::denied);
            var leases=row.row().control().reads().stream().filter(r->r.id().equals(request.readId())).toList();
            if(leases.size()!=1)throw denied();
            var lease=leases.get(0);
            if(lease.fence()!=request.ownerFence() || !lease.expires().equals(request.expiresAt())
                    || !lease.principal().equals(request.principal()) || !lease.owner().equals(request.ownerId())
                    || !lease.incarnation().equals(request.ownerIncarnation()) || lease.status()!=(preparing?0:1))throw denied();
            var a=ancestor.map(n->LanceBlobReaderAncestor.newBuilder().setSourceVersion(version)
                    .setExpectedPackReceiptSha256(n.getReceiptSha256()).build());
            var heldSources=row.row().holds().stream().filter(h->h.source().equals(table.catalog()+"."+table.schema()+"."+table.table())
                    && h.phase()==org.pangrova.metastore.client.TrainingDatasetClient.Phase.PINNED).toList();
            if(heldSources.size()!=1)throw denied();
            var actualGrant=new LanceBlobReaderClient.DatasetGrant(row.row().key(),heldSources.get(0).identity(),lease.identity(),column,preparing);
            var previous=grantProof.compareAndExchange(null,actualGrant);
            if(previous!=null&&!previous.equals(actualGrant))throw denied();
            return client.datasetBlob(actor,name,uuid,selected.tableId(),selected.datasetUri(),row,lease,observedField.get(),column,preparing,a,member,
                    access.deadline(),access.workflow());
        };
        var base=read.original(selected.version(),Optional.empty(),Optional.empty()).creator();
        int physicalField=base.blobParent().orElseThrow(MetaDatasetBlobRead::denied).field();
        if(physicalField<=0)throw denied();
        observedField.set(java.util.OptionalInt.of(physicalField));
        Function<LanceDeclarationClient.Observed,ExtentReadSnapshot> reopen=row->{
            var factory=new PluginConnectorHandleFactory(MetaDatasetBlobRead.class.getClassLoader(),secrets,
                    ignored->Optional.empty(),ignored->Optional.empty(),plugins);
            try(var format=factory.acquireService(descriptor.provider(),LanceDeclarationFormat.class).orElseThrow()) {
                var key=new SourceTableKey(tenant,new SchemaTableName(table.schema(),table.table()));
                var original=format.call(f->f.project(descriptor.name(),MetaLanceInsert.declaration(key,row),row.version(),row.rows()));
                return MetaBlobParent.from(descriptor,original,row).held(original);
            }finally{factory.shutdown();}
        };
        var held=reopen.apply(base);
        var catalogWire=org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor);
        if(!org.pangrova.protocol.source.SourceSnapshotCodec.encodeExtent(held.snapshot().reference(),catalogWire)
                .equals(org.pangrova.protocol.source.SourceSnapshotCodec.encodeExtent(selected,catalogWire)))throw denied();
        Runnable current=()->{
            var confirmed=read.original(selected.version(),Optional.empty(),Optional.empty());
            if(!confirmed.creator().equals(base)||confirmed.frame().isPresent())throw denied();
        };
        var receipts=new MetaBlobOriginalReceipts(policy.sourceFrames().get(),base,held,reopen,read,current,access.workflow());
        var wire=ExecutionOwnerIdentity.newBuilder().setOwnerId(grant.ownerId()).setOwnerIncarnation(grant.ownerIncarnation())
                .setFencingToken(grant.fencingToken()).build();
        return WorkerNativeDatasetControl.originalDatasetExtentReader(descriptor,session,policy.workers(),policy.client(),policy.ossReader(),
                held,wire,runtime.executionAuthorityEpoch(),Math.min(request.expiresAt().toEpochMilli(),access.deadline().toEpochMilli()),
                receipts,current,worker,preparing,(elected,role,command)->{
                    current.run();var issued=MetaQueryOwner.from(runtime).requireOwner(grant,request.readId(),access.deadline());
                    var queued=state.journalEvent(org.pangrova.query.api.enums.QueryState.QUEUED,()->{throw denied();});
                    var r=new LanceBlobReaderClient.Request(issued,state.journalAcceptanceSha256(queued),access.principal(),tenant,access.revision(),
                        descriptor.name(),descriptor.incarnationId(),descriptor.revision(),table.schema(),table.table(),uuid,selected.version(),physicalField,1);
                    return runtime.sourcePublicationAuthority().originalBlobReaders().issue(LanceBlobReaderClient.RuntimeGrant.dataset(r,grantProof.get()),
                        runtime.lancePublication().originalReaderWorker(elected,role,command.deadline()),command,access.workflow());
                });
    }
    private static SecurityException denied(){return new SecurityException("Missing exact original Dataset Blob read lease");}
}
