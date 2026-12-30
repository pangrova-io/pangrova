package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.OrdinaryIcebergAppendClient;
import org.pangrova.metastore.client.SourceObjectTransfer;
import org.pangrova.metastore.client.TransferTarget;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Every SDK callback crosses the same original query/owner Meta route. No local journal or object listing. */
record MetaOrdinaryIcebergSlots(CatalogWriteObjectReservation.Plan plan, OrdinaryIcebergAppendClient client,
        OrdinaryIcebergAppendClient.Owner owner, Instant deadline, MetaCallDeadline workflow, Runnable checkOwner, java.util.concurrent.ConcurrentMap<UUID,String> pendingAcknowledgements)
        implements CatalogWriteObjectReservation.Authority {
    MetaOrdinaryIcebergSlots(CatalogWriteObjectReservation.Plan plan, OrdinaryIcebergAppendClient client,
            OrdinaryIcebergAppendClient.Owner owner, Instant deadline, MetaCallDeadline workflow, Runnable checkOwner) {
        this(plan,client,owner,deadline,workflow,checkOwner,new java.util.concurrent.ConcurrentHashMap<>());
    }
    MetaOrdinaryIcebergSlots {
        var w=owner.write();var s=w.scope();
        if (!w.owner().anchor().executionId().equals(plan.executionId()) || !w.commitFingerprint().equals(plan.fingerprint())
                || !s.tenant().equals(plan.tenant()) || !s.catalog().equals(plan.deployment().catalog())
                || !s.catalogIncarnation().equals(plan.deployment().incarnation()) || w.catalogRevision()!=plan.deployment().revision()
                || !s.schema().equals(plan.schema()) || !s.table().equals(plan.table()) || !s.tableUuid().equals(plan.tableUuid())
                || (plan.baseSnapshot()==-1)!=(owner.write().expectedHeadRevision()==1) || plan.baseSnapshot()==0 || plan.baseSnapshot() < -1 || !owner.tableRoot().equals(plan.scope().tableRoot())
                || owner.base().revision().provider()!=plan.provider() || !owner.base().revision().scopeSha256().equals(plan.scope().namespaceId())) {
            throw new SecurityException("Original SDK slot authority does not match the foreground writer");
        }
    }
    private static UUID id(String uri) {
        var bytes=ByteBuffer.wrap(Sha256Digests.sha256().digest(uri.getBytes(StandardCharsets.UTF_8)));
        return new UUID(bytes.getLong(), bytes.getLong());
    }
    private OrdinaryIcebergAppendClient.Slot bind(CatalogWriteObjectReservation slot) {
        if (!plan.equals(slot.plan()) || !id(slot.uri()).equals(slot.id())) throw new SecurityException("Foreign original SDK slot");
        return new OrdinaryIcebergAppendClient.Slot(owner,slot.id(),slot.uri(), new TransferTarget(plan.provider(),plan.scope().namespaceId(),
                slot.objectKey(),slot.bytes(),slot.sha256()));
    }
    private OrdinaryIcebergAppendClient.Row exact(CatalogWriteObjectReservation slot) throws IOException {
        var key=bind(slot);long lo=slot.id().getLeastSignificantBits();long hi=slot.id().getMostSignificantBits();
        var before=new UUID(lo==0?hi-1:hi,lo-1);
        var rows=client.page(owner,before.equals(new UUID(0,0))?null:before,1,deadline,workflow);
        if (rows.size()!=1 || !rows.get(0).slot().equals(key)) throw new IOException("Missing original managed Iceberg slot");
        return rows.get(0);
    }
    @Override public List<CatalogWriteObjectReservation.Recorded> recoverPage(UUID after,int maximum){
        checkOwner.run();
        return client.page(owner,after,maximum,deadline,workflow).stream().map(r->{
            var s=r.slot();var c=new CatalogWriteObjectReservation(s.id(),plan,s.uri(),s.target().sizeBytes(),s.target().contentSha256());
            if (!s.equals(bind(c))) throw new SecurityException("Original slot changed between catalog and SDK");
            var state=switch(r.phase()){case 1->CatalogWriteObjectState.RESERVED;case 2->CatalogWriteObjectState.STARTED;
                case 3->CatalogWriteObjectState.ACKNOWLEDGED;case 4->CatalogWriteObjectState.VERIFIED;default->throw new SecurityException("Unknown slot phase");};
            return new CatalogWriteObjectReservation.Recorded(c,state,r.original().map(v->v.revision()));
        }).toList();
    }
    @Override public CatalogWriteObjectReservation reserve(String uri,long bytes,String sha)throws IOException{
        checkOwner.run();var slot=new CatalogWriteObjectReservation(id(uri),plan,uri,bytes,sha);
        MetaSourceObjects.committed(client.mutateOrResolve(bind(slot),new SourceObjectTransfer.Reserve(),deadline,workflow));
        return slot;
    }
    @Override public void start(CatalogWriteObjectReservation slot)throws IOException{
        checkOwner.run();var key=bind(slot);
        var result=client.mutate(key,new SourceObjectTransfer.Start(),deadline,workflow);
        if (!(result instanceof SourceObjectTransfer.Entered fresh)) throw new IOException("Original Iceberg START was not freshly entered");
        String start=fresh.claimStart(key,deadline,workflow);
        if (pendingAcknowledgements.putIfAbsent(slot.id(),start)!=null) throw new IOException("Duplicate in-flight Iceberg START");
    }
    @Override public void acknowledge(CatalogWriteObjectReservation slot,ExactObjectRevision original)throws IOException{
        slot.requireRevision(original);var key=bind(slot);
        String start=pendingAcknowledgements.get(slot.id());
        if(start==null) throw new IOException("No original in-flight SDK provider submission");
        // Only deposit this exact version. Observation and VERIFY must still have
        // a live foreground owner; neither can be recovered from a guessed HEAD.
        var cap=java.time.Duration.ofSeconds(5);var custody=MetaCallDeadline.absoluteAfter(cap);
        MetaSourceObjects.committed(client.mutateOrResolve(key,new SourceObjectTransfer.Ack(start,original),custody,MetaCallDeadline.start(custody,cap)));
        pendingAcknowledgements.remove(slot.id(),start);
    }
    @Override public ExactObjectRevision acknowledged(CatalogWriteObjectReservation slot)throws IOException{
        checkOwner.run();return exact(slot).original().orElseThrow(()->new IOException("No original explicit provider acknowledgement")).revision();
    }
    @Override public CatalogObjectMembership.Receipt confirm(CatalogWriteObjectReservation slot, ExactObjectRevision original,String observedSha256)throws IOException{
        checkOwner.run();var receipt=slot.verified(original,observedSha256);var row=exact(slot);
        if (!original.equals(row.original().orElseThrow(()->new IOException("Original ACK missing")).revision())) throw new IOException("Different original Iceberg version");
        if (row.phase()!=4) MetaSourceObjects.committed(client.mutateOrResolve(row.slot(),new SourceObjectTransfer.Verify(row.start().orElseThrow(),original),deadline,workflow));
        return receipt;
    }
}
