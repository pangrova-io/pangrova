package org.pangrova.server.coordinator.bootstrap;

import static org.pangrova.metastore.client.ManagedFormatIntentCodec.*;
import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.*;
import org.pangrova.metastore.client.*;
import org.pangrova.metastore.client.ManagedNativeSlotClient.*;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient.*;
import java.io.*;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** Common, single-submission provider effects for an exact typed ordinary/private original.
 * Native proof pages use only the explicit proof writer; table objects are still written by
 * the original SDK callback. A Known receipt may recover custody but can never start a PUT.
 */
final class MetaNativeOriginalSlots {
    private static final int PAGE_BYTES=128*1024;
    interface Peer {
        /** Notification only. The next read from Meta, never the HTTP result, proves verification. */
        void verify(Write write, ByteString admission,TransferTarget sdk,Observation acknowledged,Instant end,MetaCallDeadline flow) throws IOException;
    }
    record Store(ObjectLocation location,ObjectStoreAccessor provider) {
        Store {
            Objects.requireNonNull(location);Objects.requireNonNull(provider);
            if(location.profile().type()!=StorageType.S3||provider.storageType()!=location.profile().type())throw denied();
        }
        boolean matches(TransferTarget t) {
            if(t.provider()!=provider.storageType()||!t.scopeSha256().equals(location.revisionScopeSha256()))return false;
            String prefix=location.baseKey()+"/";
            if(!t.objectKey().startsWith(prefix))return false;
            return location.exactTarget(t.objectKey().substring(prefix.length()),t.sizeBytes()).equals(t.target());
        }
        private String original(TransferObject o,OutputStream output,MetaCallDeadline flow,Runnable current,ExactObjectRangeTransfer.StreamCheckpoint authorizeRange)throws IOException{
            var r=o.revision();var path=location.requireRevisionPath(provider.storageType(),r);
            current.run();authorizeRange.run();var stat=provider.statReservedRevision(location,r,Duration.ofNanos(flow.remainingNanos()));
            if(!path.equals(stat.path())||stat.size()!=r.sizeBytes()||!r.versionId().equals(stat.immutableVersionId()))throw denied();
            String sha;try{sha=ExactObjectRangeTransfer.streamRevisionTo(provider,location,r,4L*1024*1024,output,
                n->{flow.requireLive();try{authorizeRange.run();}catch(IOException e){throw new UncheckedIOException(e);}},
                n->flow.requireLive(),()->{current.run();flow.requireLive();});}catch(UncheckedIOException e){throw e.getCause();}
            if(!Sha256Digests.equalSha256(sha,o.contentSha256()))throw denied();
            current.run();flow.requireLive();return sha;
        }
        private byte[] page(TransferObject o,int budget,MetaCallDeadline f,Runnable live)throws IOException{
            long size=o.revision().sizeBytes();
            if(size<=0||size>Math.min(budget,256*1024))throw denied();
            var b=new ByteArrayOutputStream((int)size);original(o,b,f,live,()->{});return b.toByteArray();
        }
    }
    static final class Permit {
        private final MetaNativeOriginalSlots owner;
        private final Observation admitted;private final Slot slot;
        private final AtomicBoolean deposited=new AtomicBoolean();
        private Permit(MetaNativeOriginalSlots owner,Observation v,Slot slot){this.owner=owner;admitted=v;this.slot=slot;}
        TransferTarget target(){return slot.target();}
    }
    private final Write write;private final ByteString admission;
    private final SourcePublicationAuthorityClient state;private final ManagedNativeSlotClient reads;
    private final Store proofWriter;private final Peer peer;private final Instant end;
    private final MetaCallDeadline flow;private final Runnable live;
    MetaNativeOriginalSlots(Write write,ByteString admission,SourcePublicationAuthorityClient state,ManagedNativeSlotClient reads,
            Store proofWriter,Peer peer,Instant end,MetaCallDeadline flow,Runnable requireCurrent){
        this.write=Objects.requireNonNull(write);this.admission=Objects.requireNonNull(admission);
        this.state=Objects.requireNonNull(state);this.reads=Objects.requireNonNull(reads);this.proofWriter=Objects.requireNonNull(proofWriter);
        this.peer=Objects.requireNonNull(peer);this.end=Objects.requireNonNull(end);this.flow=Objects.requireNonNull(flow);live=Objects.requireNonNull(requireCurrent);
        if(admission.size()!=32||!proofWriter.location.revisionScopeSha256().equals(write.proofNamespace().providerScopeSha256())
                ||!write.proofNamespace().rootUri().equals("s3://"+proofWriter.location.profile().bucket()+"/"+proofWriter.location.baseKey()))throw denied();
    }
    private Observation current(TransferTarget sdk)throws IOException{
        return current(sdk,false);
    }
    private Observation current(TransferTarget sdk,boolean checkpoint)throws IOException{
        live.run();flow.requireLive();return reads.read(write,admission,sdk,false,checkpoint,(o,n)->proofWriter.page(o,n,flow,live),end,flow);
    }
    private static OriginalCall call(SourcePublicationAuthorityClient state,Write w,Action act,Instant end){
        return state.originalManagedFormat(w,act,nativeOperation(w,act),end);
    }
    private static void persist(SourcePublicationAuthorityClient state,Write w,Action act,Instant end,MetaCallDeadline flow)throws IOException{
        var c=call(state,w,act,end);var v=state.mutate(c,flow);
        if(v instanceof Known)return;
        if(!(state.resolve(c,end,flow) instanceof Known))throw new IOException("Original native state transition was not confirmed");
    }
    private void control(Observation v,Step step)throws IOException{
        live.run();flow.requireLive();persist(state,write,new NativeControl(v.journal(),v.custody(),v.actor(),step),end,flow);
    }
    private BoundEffect effect(Observation v,Slot slot,Effect fx){
        return new BoundEffect(HexFormat.of().formatHex(admission.toByteArray()),new SlotEffect(slot.address(),v.journal(),slot.commitment(),fx));
    }
    private Permit enter(TransferTarget sdk,Observation before,Slot started)throws IOException{
        flow.limit(started.deadline().orElseThrow());live.run();
        var grant=effect(before,started,new ProviderAdmit(started.cut().orElseThrow(),before.actor(),started.claim().orElseThrow()));
        var c=call(state,write,grant,end);var sent=state.mutate(c,flow);
        if(!(sent instanceof Entered entered))throw new IOException("No fresh native provider admission; do not resubmit this object");
        // Freeze exactly what is needed for an ACK before allowing any external SDK invocation.
        var after=current(sdk,before.checkpoint().isPresent());var next=after.slot().orElseThrow();
        var receipt=entered.claim(c,flow);
        if(next.phase()!=Phase.ADMITTED || !next.target().equals(started.target())||!next.claim().equals(started.claim())
                ||next.cut().orElseThrow().getIndex()!=receipt.getAppliedRevision()
                ||!next.commitment().equals(HexFormat.of().formatHex(receipt.getManagedFormat().getEffectStateSha256().toByteArray()))
                ||!after.journal().equals(HexFormat.of().formatHex(receipt.getManagedFormat().getJournalSha256().toByteArray())))throw denied();
        live.run();flow.requireLive();return new Permit(this,after,next);
    }
    /** Durable original reservation only. Neither a recovered reservation nor an
     * already-known result can enter the physical SDK. */
    void reserve(TransferTarget target)throws IOException{
        var v=current(target);
        if(v.reservation().isEmpty()){
            // A real grant may be recovered later by beforePut; do not place any provider call here.
            if(v.metadataObject() && !v.slot().orElseThrow().target().equals(target))throw denied();
            return;
        }
        var requested=v.reservation().orElseThrow();if(!requested.target().equals(target))throw denied();
        control(v,requested);var persisted=current(target);
        if(persisted.reservation().isPresent())throw new IOException("Original native SDK reservation has not committed");
    }
    /** May be called only for the actual SDK target; returns a fresh grant once or fails closed. */
    Permit beforePut(TransferTarget sdk)throws IOException{
        for(int i=0;i<24;i++){
            var v=current(sdk);
            if(v.slot().isEmpty()){if(v.metadataObject()||v.pageBytes().isEmpty())throw denied();control(v,new ReserveNamePage(v.path()));continue;}
            var slot=v.slot().orElseThrow();
            if(v.metadataObject()&&!slot.target().equals(sdk))throw denied();
            switch(slot.phase()){
                case RESERVED -> {
                    var until=(end.isBefore(v.validThrough())?end:v.validThrough()).truncatedTo(ChronoUnit.MICROS);
                    control(v,new StartSlot(slot.address(),slot.commitment(),until));
                }
                case STARTED -> {
                    // Ambiguous after a previous grant: no automatic or transport replay.
                    var permit=enter(sdk,v,slot);
                    if(v.metadataObject())return permit;
                    putProofPage(v,permit);
                }
                case ADMITTED -> throw new IOException("Original provider admission has no acknowledged version; no second PUT");
                case ACKNOWLEDGED -> {
                    if(v.metadataObject())throw new IOException("Original SDK object is acknowledged; recover it instead of writing again");
                    confirmedByPeer(sdk,v);
                }
                case VERIFIED -> {
                    if(v.metadataObject())throw new IOException("Original SDK object was already verified; no second PUT");
                    control(v,new ConfirmNamePage(v.path()));
                }
            }
        }
        throw new IOException("Original native name work did not reach the SDK slot");
    }
    private void putProofPage(Observation v,Permit permit)throws IOException{
                    var raw=v.pageBytes();var target=permit.target();
                    if(raw.isEmpty()||raw.size()>PAGE_BYTES||!proofWriter.matches(target)||raw.size()!=target.sizeBytes()
                            ||!Sha256Digests.equalSha256(Sha256Digests.sha256Hex(raw.toByteArray()),target.contentSha256()))throw denied();
                    String relative=target.objectKey().substring(proofWriter.location.baseKey().length()+1);
                    live.run();var actual=proofWriter.provider.putReservedRevision(proofWriter.location,relative,raw.newInput(),raw.size(),
                            "application/octet-stream",Duration.ofNanos(flow.remainingNanos()));
                    acknowledge(permit,actual);
    }
    private void checkpoint(TransferTarget sdk)throws IOException{
        for(int i=0;i<24;i++){
            var v=current(sdk,true);var k=v.checkpoint().orElseThrow();
            if(k.stage()==1||k.stage()==3){control(v,new CheckpointBoundary(k.source(),k.stage()==3));continue;}
            if(k.stage()==4)return;
            if(k.stage()!=2||v.metadataObject()||v.pageBytes().isEmpty())throw denied();
            if(v.slot().isEmpty()){control(v,new CheckpointPage(v.path(),false));continue;}
            var slot=v.slot().orElseThrow();if(!(slot.address() instanceof WriteCheckpoint))throw denied();
            switch(slot.phase()){
                case RESERVED->{var until=end.isBefore(v.validThrough())?end:v.validThrough();
                    control(v,new StartSlot(slot.address(),slot.commitment(),until.truncatedTo(ChronoUnit.MICROS)));}
                case STARTED->putProofPage(v,enter(sdk,v,slot));
                case ADMITTED->throw new IOException("Original checkpoint page has an unresolved provider admission; no second PUT");
                case ACKNOWLEDGED->confirmedByPeer(sdk,v);
                case VERIFIED->control(v,new CheckpointPage(v.path(),true));
            }
        }
        throw new IOException("Original checkpoint was not sealed in the bounded writer workflow");
    }
    void acknowledge(Permit permit,ExactObjectRevision actual)throws IOException{
        if(permit==null||permit.owner!=this||!permit.target().target().acknowledged(actual.versionId()).equals(actual))throw denied();
        if(!permit.deposited.compareAndSet(false,true))throw new IOException("Original provider reply was already deposited or is unresolved");
        var v=permit.admitted;var slot=permit.slot;
        var action=effect(v,slot,new Acknowledge(slot.cut().orElseThrow(),v.actor(),slot.claim().orElseThrow(),actual,slot.target().contentSha256()));
        var cap=Duration.ofSeconds(5);var until=MetaCallDeadline.absoluteAfter(cap);
        persist(state,write,action,until,MetaCallDeadline.start(until,cap));
    }
    void awaitVerified(TransferTarget sdk,ExactObjectRevision actual)throws IOException{
        var v=current(sdk);var slot=v.slot().orElseThrow();
        if(!v.metadataObject()||!slot.target().equals(sdk)||!slot.original().orElseThrow().revision().equals(actual))throw denied();
        if(slot.phase()==Phase.ACKNOWLEDGED){v=confirmedByPeer(sdk,v);slot=v.slot().orElseThrow();}
        if(!v.metadataObject()||slot.phase()!=Phase.VERIFIED||!slot.original().orElseThrow().revision().equals(actual))throw denied();
        checkpoint(sdk);
    }
    private Observation confirmedByPeer(TransferTarget sdk,Observation acknowledged)throws IOException{
        IOException lost=null;
        try{peer.verify(write,admission,sdk,acknowledged,end,flow);}catch(IOException e){lost=e;}
        // May have committed even when the HTTP acknowledgement was lost. Resolve by
        // the original Meta read only; never repeat a provider request on uncertainty.
        var observed=current(sdk,acknowledged.checkpoint().isPresent());var prior=acknowledged.slot().orElseThrow();var slot=observed.slot().orElseThrow();
        if(observed.metadataObject()!=acknowledged.metadataObject() || slot.phase()!=Phase.VERIFIED
                || slot.address().getClass()!=prior.address().getClass() || !slot.address().reservation().equals(prior.address().reservation()) || !slot.target().equals(prior.target())
                || !slot.original().equals(prior.original())){
            if(lost!=null)throw lost;throw new IOException("Independent verification is not present on the original Meta slot");
        }
        return observed;
    }
    /** Installed on the separate proof observer only. No writer client or write capability is accepted here. */
    static void verify(Write w,ByteString admission,TransferTarget sdk,SourcePublicationAuthorityClient state,
           ManagedNativeSlotClient reads,Store proofRead,List<Store> dataRead,String incomingWriter,boolean checkpoint,Instant end,MetaCallDeadline flow,Runnable current)throws IOException{
        current.run();var v=reads.read(w,admission,sdk,true,checkpoint,(o,n)->proofRead.page(o,n,flow,current),end,flow);var slot=v.slot().orElseThrow();
        if(slot.phase()!=Phase.ACKNOWLEDGED||!v.peer().certificateSha256().equals(incomingWriter)||v.actor().certificateSha256().equals(w.owner().coordinatorCertificate()))throw denied();
        var actual=slot.original().orElseThrow();var target=slot.target();Store route;
        if(v.metadataObject()){
            if(!sdk.equals(target))throw denied();var matching=dataRead.stream().filter(x->x.matches(target)).toList();
            if(matching.size()!=1)throw denied();route=matching.get(0);
        }else{if(!proofRead.matches(target))throw denied();route=proofRead;}
        ExactObjectRangeTransfer.StreamCheckpoint selected=()->{
            var latest=reads.read(w,admission,sdk,true,checkpoint,(o,n)->proofRead.page(o,n,flow,current),end,flow);
            if(!latest.journal().equals(v.journal())||!latest.custody().equals(v.custody())||!latest.actor().equals(v.actor())
                    ||!latest.peer().equals(v.peer())||!latest.slot().equals(v.slot()))throw denied();
        };
        var digest=route.original(actual,OutputStream.nullOutputStream(),flow,current,selected);
        current.run();flow.requireLive();
        persist(state,w,new NativeControl(v.journal(),v.custody(),v.actor(),new VerifySlot(slot.address(),slot.commitment(),actual,digest)),end,flow);
    }
    private static SecurityException denied(){return new SecurityException("Mismatched original native write, route or independent provider evidence");}
}
