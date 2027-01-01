package org.pangrova.connector.iceberg;

import org.apache.iceberg.*;
import org.apache.iceberg.util.SnapshotUtil;
import org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.protocol.catalog.*;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.WriteOutputBinding;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Actual independent Apache Iceberg reopen. Neither source elections nor current SDK members can be asserted by the other side. */
final class IcebergIndependentSdkReopen {
    private IcebergIndependentSdkReopen(){}
    static IcebergCatalogPublication.Evidence verify(IcebergSdkReopen.Input input,IcebergSdkReopen.Reader reader,Runnable current)throws IOException{
        current.run();var original=input.input();original.require(input.bindingHash(),input.electedHash());
        var plan=input.plan();var bind=WriteOutputBinding.parseFrom(original.binding());
        var role=bind.getConnector();var catalog=role.getCatalog();var wire=role.getOutputHandle();var codec=new IcebergOutputHandleCodec();
        if(!bind.hasConnector()||!role.hasCatalog()||!role.hasOutputHandle()||!"iceberg".equals(catalog.getConnectorProvider())
                ||!catalog.getCatalogName().equals(plan.deployment().catalog())||!catalog.getCatalogIncarnationId().equals(plan.deployment().incarnation())
                ||catalog.getCatalogRevision()!=plan.deployment().revision()||!wire.getTypeUrl().equals(codec.typeUrl())
                ||!codec.supportsDecodeVersion(wire.getCodecVersion())||!wire.getPayloadChecksum().equals(ProtocolChecksums.sha256(wire.getPayload())))throw denied();
        var handle=(IcebergOutputTableHandle)codec.deserialize(wire.getCodecVersion(),wire.getPayload().toByteArray());
        if(handle.formatVersion()!=2||!handle.tableUuid().equals(plan.tableUuid().toString())||!handle.schemaName().equals(plan.schema())||
            !handle.tableName().equals(plan.table())||!handle.tableLocation().equals(plan.scope().tableRoot())||handle.baseSnapshotId()!=plan.baseSnapshot()
            ||!"INSERT".equals(handle.writeMode())||IcebergReservedWritePlan.requireExactOperation(handle)!=IcebergPublicationOperation.APPEND
            ||input.privateRefresh()&&handle.requiresOriginalSdkPublication())throw denied();
        var fragments=original.fragments().stream().map(com.google.protobuf.ByteString::toByteArray).toList();
        var winners=IcebergAppendWinner.receipts(plan,IcebergIssuedWrite.originalOutputHandleSha256(original.binding().toByteArray()),fragments);
        IcebergAppendWinner.requireOriginals(winners,input.selected());
        try(var io=new IcebergReopenFileIO(input,reader,current)){
            var base=IcebergPublicationMetadata.read(io,input.base().uri());var next=IcebergPublicationMetadata.read(io,input.next().uri());
            if(base.lastSequenceNumber()!=input.baseSequence()||next.currentSnapshot()==null
                ||!IcebergWriteCandidate.candidateUri(plan,base).equals(input.next().uri()))throw denied();
            IcebergPublicationProof.requireDeclaration(handle,base);IcebergPublicationProof.requireDeclaration(handle,next);
            IcebergPublicationProof.requireSnapshotParent(plan,new IcebergCatalogPublication.Request(input.base().uri(),input.next().uri()),base,next,DataOperations.APPEND);
            IcebergPublicationProof.requireUnchangedHistory(base,next);
            var table=new BaseTable(new StaticTableOperations(base,io),plan.qualifiedTable());
            var child=new BaseTable(new StaticTableOperations(next,io),plan.qualifiedTable());
            var marked=new ArrayList<Snapshot>();
            for(var snapshot:child.snapshots()){if(plan.fingerprint().equals(snapshot.summary().get(IcebergDistributedCommitMarker.FINGERPRINT)))marked.add(snapshot);}
            if(marked.size()!=1||marked.get(0).snapshotId()!=next.currentSnapshot().snapshotId()
                ||!SnapshotUtil.isAncestorOf(child,next.currentSnapshot().snapshotId(),marked.get(0).snapshotId()))throw denied();
            var marker=marked.get(0).summary();
            if(!plan.executionId().equals(marker.get(IcebergDistributedCommitMarker.EXECUTION_ID))||!plan.tenant().equals(marker.get(IcebergDistributedCommitMarker.TENANT_ID))
                ||!Long.toString(plan.baseSnapshot()).equals(marker.get(IcebergDistributedCommitMarker.BASE_SNAPSHOT_ID))
                ||!handle.declarationProperties().equals(IcebergSnapshotDeclarations.properties(marker))
                ||List.of(IcebergDistributedCommitMarker.COPY_FILE_KEY,IcebergDistributedCommitMarker.COPY_LOAD_GENERATION,
                    IcebergDistributedCommitMarker.COPY_CLAIM_DIGEST,IcebergDistributedCommitMarker.COPY_TABLE_UUID).stream().anyMatch(marker::containsKey))throw denied();
            var expected=IcebergWriteFiles.reopenedFiles(handle,table,IcebergPublicationOperation.APPEND,input.privateRefresh(),fragments);
            var inherited=new HashMap<String,String>();var actual=new HashMap<String,String>();
            if(base.currentSnapshot()!=null){
                var origins=sorted();IcebergPublicationProof.verifyClosure(base,io,r->IcebergPublicationProof.add(origins,r),f->IcebergPublicationProof.addDescriptor(base,inherited,f));
                if(!origins.keySet().equals(input.parent().keySet()))throw denied();
                IcebergPublicationProof.evidence(plan,base,origins,input.parent());
            }
            var members=sorted();IcebergPublicationProof.verifyClosure(next,io,r->IcebergPublicationProof.add(members,r),f->IcebergPublicationProof.addDescriptor(next,actual,f));
            IcebergPublicationProof.requireExactWinners(base,expected,inherited,actual,IcebergPublicationOperation.APPEND);
            if(!members.keySet().equals(input.selected().keySet()))throw denied();
            var observed=IcebergPublicationProof.evidence(plan,next,members,input.selected());current.run();return observed;
        }
    }
    private static Map<String,CatalogObjectMembership.Required> sorted(){return new TreeMap<>((a,b)->Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8),b.getBytes(StandardCharsets.UTF_8)));}
    private static SecurityException denied(){return new SecurityException("Not the selected original SDK APPEND or private refresh");}
}
