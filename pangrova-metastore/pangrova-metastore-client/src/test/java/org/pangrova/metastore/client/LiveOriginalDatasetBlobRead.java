package org.pangrova.metastore.client;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;

/** Independent process fixture for one held Dataset source and one original physical Blob read. */
record LiveOriginalDatasetBlobRead(MetaClient client,MetaClient taskWindow,MetaRoute source,MetaRoute execution) {
    void observe(DataInputStream in,DataOutputStream out)throws IOException { observe(in,out,false); }
    void observe(DataInputStream in,DataOutputStream out,boolean flight)throws IOException {
        String tenant=in.readUTF(),principal=in.readUTF();
        var key=new TrainingDatasetClient.Key(tenant,in.readUTF(),in.readUTF(),in.readUTF(),in.readLong());
        String catalog=in.readUTF(),schema=in.readUTF(),table=in.readUTF(),fingerprint=in.readUTF(),readId=in.readUTF();
        int phase=-1;String id="";boolean drained=false;Window selected=null;
        try {
            require(fingerprint.matches("[0-9a-f]{64}"));
            var limit=Duration.ofSeconds(5);var end=MetaCallDeadline.absoluteAfter(limit);var budget=MetaCallDeadline.start(end,limit);
            var a=client.sourceCatalogAuthority(source);
            var member=(SourceCatalogAuthorityClient.ActiveTenantMembership)a.readTenantMembership(principal,OptionalLong.empty(),end,budget);
            require(tenant.equals(member.tenant()));
            var read=new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT,catalog,schema,table);
            var acl=(SourceCatalogAuthorityClient.VerifiedCatalogAcl)a.readCatalogAcl(tenant,principal,Optional.of(read),
                    OptionalLong.of(member.authorizationRevision()),end,budget);
            require(acl.observation().authorized());
            var api=client.sourcePublicationAuthority(source).trainingDatasets();
            var actual=api.find(key,end,budget).orElseThrow();var row=actual.row();
            require(actual.authorizationRevision()==member.authorizationRevision() && row.key().equals(key) && row.principal().equals(principal));
            var holds=row.holds().stream().filter(v->v.source().equals(catalog+"."+schema+"."+table)).toList();require(holds.size()==1);
            var held=holds.get(0);var provenance=held.lance().orElseThrow();
            require(held.phase()==TrainingDatasetClient.Phase.PINNED && provenance.snapshot()>0
                    && HexFormat.of().formatHex(provenance.membership().toByteArray()).equals(fingerprint));
            var matches=row.control().reads().stream().filter(l->l.principal().equals(principal)
                    && (readId.isEmpty() ? l.status()==0 || l.status()==1 : l.id().equals(readId))).toList();
            require(matches.size()==1);var lease=matches.get(0);
            var exact=api.findRead(lease.id(),end,budget).orElseThrow();
            require(exact.authorizationRevision()==actual.authorizationRevision() && exact.revision()==actual.revision() && exact.row().equals(row));
            require(!lease.request().isEmpty() && lease.request().size()<=65536
                    && !row.control().records().isEmpty() && row.control().records().size()<=262144);
            var original=CanonicalJsonMapper.readTree(lease.request().toStringUtf8());
            var ledger=CanonicalJsonMapper.readTree(row.control().records().toStringUtf8());var k=original.required("key");var i=k.required("id");
            require(original.required("readId").textValue().equals(lease.id())
                    && original.required("principal").textValue().equals(principal) && original.required("ownerId").textValue().equals(lease.owner())
                    && original.required("ownerIncarnation").textValue().equals(lease.incarnation()) && original.required("fence").longValue()==lease.fence()
                    && original.required("manifest").textValue().equals(ledger.required("snapshot").required("manifestSha256").textValue())
                    && k.required("version").longValue()==key.version() && i.required("tenantId").textValue().equals(tenant)
                    && i.required("catalogName").textValue().equals(key.catalog()) && i.required("schemaName").textValue().equals(key.schema())
                    && i.required("datasetName").textValue().equals(key.dataset())
                    && original.required("columns").isArray() && original.required("columns").size()==1
                    && "payload".equals(original.required("columns").get(0).textValue()));
            var anchor=client.readCurrentExecutionAnchor(execution,lease.id(),end,OptionalLong.empty());
            if(lease.status()==3)require(exact.retired() && anchor.isEmpty() && !exact.readAuthorized());
            else {
                require(!exact.retired() && anchor.isPresent());var owner=anchor.orElseThrow();
                require(owner.ownerId().equals(lease.owner()) && owner.ownerIncarnation().equals(lease.incarnation())
                        && owner.fencingToken()==lease.fence());
            }
            if(flight)selected=window(lease,end,budget);
            require(api.findRead(lease.id(),end,budget).filter(exact::equals).isPresent());
            member.requireLive();acl.requireLive();budget.requireLive();
            id=lease.id();phase=lease.status();drained=phase==3;
        } catch(RuntimeException|IOException unavailable){out.writeBoolean(false);return;}
        out.writeBoolean(true);out.writeUTF(id);out.writeByte(phase);out.writeBoolean(drained);
        if(flight){
            out.writeLong(selected.opened());out.writeUTF(selected.task());out.writeUTF(selected.attempt());out.writeUTF(selected.worker());
            out.writeUTF(selected.checksum());out.writeBoolean(selected.released());
        }
    }
    private record Window(long opened,String task,String attempt,String worker,String checksum,boolean released){}
    /** Only the original holder/authorized declared field reaches this query; no payload or roster location is exported. */
    private Window window(TrainingDatasetClient.Lease lease,java.time.Instant end,MetaCallDeadline budget)throws IOException{
        var route=MetaWireCodec.encodeRoute(execution);
        var method=MetaWireCodec.boundedResponse(org.pangrova.protocol.meta.v1.TaskWindowServiceGrpc.getReadTaskWindowMethod(),
                org.pangrova.protocol.meta.v1.ReadTaskWindowResponse.parser(),64*1024);
        var read=org.pangrova.protocol.meta.v1.ReadTaskWindowRequest.newBuilder().setRoute(route).setExecutionId(lease.id())
                .setWindowId(com.google.protobuf.ByteString.copyFromUtf8("dataset-blob-flight/v1")).setWindowAttemptNumber(1)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(end)).build();
        var answer=MetaClient.unary(taskWindow.channel(),method,read,16*1024,budget);require(answer.hasObservation());
        var v=answer.getObservation();MetaWireCodec.requireLog(v.getApplied());
        ExecutionOwnerClient.requireObserved(v.getObservedAt(),read.getAbsoluteDeadline());
        require(v.getRoute().equals(route) && v.getExecutionId().equals(lease.id()) && v.getWindowId().equals(read.getWindowId())
                && v.hasOpenedRevision() && v.getOpenedRevision()>0 && Long.compareUnsigned(v.getApplied().getIndex(),v.getOpenedRevision())>=0
                && v.getWindowAttemptNumber()==1 && v.getSlotCount()==1 && v.getExpectedSlots()==1 && v.getSlotsCount()==1
                && v.getSlotsReserved()==1 && v.hasCreditsUsed() && v.hasReleased() && v.getOwnerFence().getExecutionId().equals(lease.id())
                && v.getOwnerFence().getOwnerId().equals(lease.owner()) && v.getOwnerFence().getOwnerIncarnation().equals(lease.incarnation())
                && v.getOwnerFence().getFencingToken()==lease.fence());
        var slot=v.getSlots(0);
        require(slot.hasSlotIndex() && slot.getSlotIndex()==0 && slot.getSinkValue()==2 && slot.getAttemptNumber()==1 && !slot.getTaskId().isBlank()
                && slot.getAttemptId().size()==16 && slot.getWorkerIncarnationSha256().size()==32 && slot.getRequestChecksum().size()==32
                && slot.getPlanRosterSha256().size()==32 && slot.getPlanRosterSha256().equals(v.getPlanRosterSha256())
                && slot.getWorkerIncarnationSha256().equals(v.getParticipantSetSha256()) && slot.hasCreditReleased());
        if(v.getReleased())require(v.getCreditsUsed()==0&&slot.getCreditReleased()&&slot.getDrainStateValue()==3
                &&(v.getStateValue()==2&&slot.getStateValue()==3 || v.getStateValue()==3&&slot.getStateValue()==4));
        else require(v.getStateValue()==1&&v.getCreditsUsed()==1&&!slot.getCreditReleased()&&slot.getStateValue()==2
                &&(slot.getDrainStateValue()==1||slot.getDrainStateValue()==2||slot.getDrainStateValue()==0));
        var hex=HexFormat.of();return new Window(v.getOpenedRevision(),slot.getTaskId(),hex.formatHex(slot.getAttemptId().toByteArray()),
                hex.formatHex(slot.getWorkerIncarnationSha256().toByteArray()),hex.formatHex(slot.getRequestChecksum().toByteArray()),v.getReleased());
    }
    private static void require(boolean ok){if(!ok)throw new IllegalStateException("Original Dataset Blob read changed");}
}
