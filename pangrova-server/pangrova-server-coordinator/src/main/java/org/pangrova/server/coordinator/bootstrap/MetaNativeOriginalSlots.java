package org.pangrova.server.coordinator.bootstrap;

import static org.pangrova.metastore.client.ManagedFormatIntentCodec.*;
import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.*;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergMembershipStream;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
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
        default void sdk(Write w,ByteString a,TransferTarget t,ManagedNativeSlotClient.SdkSelection s,
                org.pangrova.protocol.catalog.IcebergSdkReopen.Elected original,Instant end,MetaCallDeadline flow)throws IOException{
            throw new IOException("Independent SDK observer is not installed");
        }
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
        String original(TransferObject o,OutputStream output,MetaCallDeadline flow,Runnable current,ExactObjectRangeTransfer.StreamCheckpoint authorizeRange)throws IOException{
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
    private Observation observeLike(TransferTarget sdk,Observation v)throws IOException{
        if(v.archive().isEmpty())return current(sdk,v.checkpoint().isPresent());
        live.run();flow.requireLive();return reads.archive(write,admission,sdk,false,end,flow);
    }
    private static OriginalCall call(SourcePublicationAuthorityClient state,Write w,Action act,Instant end){
        return state.originalManagedFormat(w,act,nativeOperation(w,act),end);
    }
    static void persist(SourcePublicationAuthorityClient state,Write w,Action act,Instant end,MetaCallDeadline flow)throws IOException{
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
        var after=observeLike(sdk,before);var next=after.slot().orElseThrow();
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
    /** Original SDK contract. The selected parent is the real elected write's source;
     * its positive snapshot must never be inferred from a current catalog lookup. */
    CatalogWriteObjectReservation.Authority authority(CatalogWriteObjectReservation.Plan plan,IcebergOriginalWriteParent originalParent){
        Objects.requireNonNull(plan);Objects.requireNonNull(originalParent);
        var identity=write.identity();var parent=originalParent.identity();var metadata=originalParent.metadata().revision();
        if(write.format()!=Format.ICEBERG||!write.owner().anchor().executionId().equals(plan.executionId())
                ||!write.fingerprint().equals(plan.fingerprint())||!plan.tenant().equals(identity.tenant())
                ||!plan.deployment().catalog().equals(identity.catalog())||!plan.deployment().incarnation().equals(identity.deploymentIncarnation())
                ||plan.deployment().revision()!=identity.deploymentRevision()||!plan.schema().equals(identity.schema())||!plan.table().equals(identity.table())
                ||!plan.tableUuid().equals(identity.tableUuid())||!plan.controlTableId().equals(identity.tableUuid())||!parent.tableUuid().equals(plan.tableUuid())
                ||!plan.scope().namespaceId().equals(identity.storageNamespaceSha256())||!metadata.scopeSha256().equals(plan.scope().namespaceId())
                ||metadata.provider()!=plan.provider()||!identity.tableRoot().equals(plan.scope().tableRoot())||!parent.tableRoot().equals(identity.tableRoot())
                ||parent.snapshot()!=plan.baseSnapshot()||originalParent.initial()!=(write.baseHeadRevision()==1))throw denied();
        return new SdkAuthority(plan);
    }
    private final class SdkAuthority implements CatalogWriteObjectReservation.Authority {
        private final CatalogWriteObjectReservation.Plan plan;
        private final java.util.concurrent.atomic.AtomicReference<Permit> inFlight=new java.util.concurrent.atomic.AtomicReference<>();
        SdkAuthority(CatalogWriteObjectReservation.Plan plan){this.plan=plan;}
        @Override public CatalogWriteObjectReservation.Plan plan(){return plan;}
        private ManagedNativeSlotClient.ProofPages pages(){return (o,n)->proofWriter.page(o,n,flow,live);}
        private CatalogWriteObjectReservation.Recorded record(ManagedNativeSlotClient.InventoryRow row){
            var t=row.target();if(t.provider()!=plan.provider()||!t.scopeSha256().equals(plan.scope().namespaceId()))throw denied();
            var root=java.net.URI.create(plan.scope().tableRoot());
            var uri=root.getScheme()+"://"+root.getRawAuthority()+"/"+t.objectKey();
            var slot=new CatalogWriteObjectReservation(row.id(),plan,uri,t.sizeBytes(),t.contentSha256());
            if(!slot.objectKey().equals(t.objectKey()))throw denied();
            var phase=switch(row.phase()){
                case RESERVED->CatalogWriteObjectState.RESERVED;case STARTED,ADMITTED->CatalogWriteObjectState.STARTED;
                case ACKNOWLEDGED->CatalogWriteObjectState.ACKNOWLEDGED;case VERIFIED->CatalogWriteObjectState.VERIFIED;};
            return new CatalogWriteObjectReservation.Recorded(slot,phase,row.original().map(TransferObject::revision));
        }
        private TransferTarget target(CatalogWriteObjectReservation slot){
            if(!plan.equals(slot.plan()))throw denied();return new TransferTarget(plan.provider(),plan.scope().namespaceId(),slot.objectKey(),slot.bytes(),slot.sha256());
        }
        private CatalogWriteObjectReservation.Recorded exact(CatalogWriteObjectReservation slot)throws IOException{
            live.run();flow.requireLive();var row=record(reads.approvedTarget(write,admission,target(slot),pages(),end,flow));
            if(!row.slot().equals(slot))throw denied();return row;
        }
        @Override public List<CatalogWriteObjectReservation.Recorded> recoverPage(UUID after,int maximum)throws IOException{
            live.run();flow.requireLive();
            return reads.approvedInventory(write,admission,after,maximum,pages(),end,flow).stream().map(this::record).toList();
        }
        @Override public CatalogWriteObjectReservation reserve(String uri,long bytes,String sha)throws IOException{
            var root=java.net.URI.create(plan.scope().tableRoot());var url=java.net.URI.create(uri);
            if(!root.getScheme().equals(url.getScheme())||!root.getRawAuthority().equals(url.getRawAuthority())
                    ||!uri.startsWith(plan.scope().tableRoot()+"/metadata/")||url.getRawQuery()!=null||url.getRawFragment()!=null)throw denied();
            var t=new TransferTarget(plan.provider(),plan.scope().namespaceId(),url.getPath().substring(1),bytes,sha);
            MetaNativeOriginalSlots.this.reserve(t);
            var row=record(reads.approvedTarget(write,admission,t,pages(),end,flow));
            if(!row.slot().uri().equals(uri))throw denied();return row.slot();
        }
        @Override public void start(CatalogWriteObjectReservation slot)throws IOException{
            exact(slot);if(inFlight.get()!=null)throw new IOException("An original SDK object is already in flight");
            var p=beforePut(target(slot));if(!inFlight.compareAndSet(null,p))throw new IOException("Concurrent original SDK submission");
        }
        @Override public void acknowledge(CatalogWriteObjectReservation slot,ExactObjectRevision original)throws IOException{
            slot.requireRevision(original);var t=target(slot);var p=inFlight.get();if(p==null||!p.target().equals(t)
                    ||!(p.slot.address() instanceof OriginalName name)||!slot.id().equals(name.reservation()))throw denied();
            MetaNativeOriginalSlots.this.acknowledge(p,original);inFlight.compareAndSet(p,null);
        }
        @Override public ExactObjectRevision acknowledged(CatalogWriteObjectReservation slot)throws IOException{
            return exact(slot).original().orElseThrow(()->new IOException("Missing original SDK acknowledgement"));
        }
        @Override public CatalogObjectMembership.Receipt confirm(CatalogWriteObjectReservation slot,ExactObjectRevision original,String sha)throws IOException{
            var receipt=slot.verified(original,sha);if(!acknowledged(slot).equals(original))throw denied();
            awaitVerified(target(slot),original);var r=exact(slot);
            if(r.state()!=CatalogWriteObjectState.VERIFIED||!r.original().orElseThrow().equals(original))throw denied();return receipt;
        }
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
        var observed=observeLike(sdk,acknowledged);var prior=acknowledged.slot().orElseThrow();var slot=observed.slot().orElseThrow();
        if(observed.metadataObject()!=acknowledged.metadataObject() || slot.phase()!=Phase.VERIFIED
                || slot.address().getClass()!=prior.address().getClass() || !slot.address().reservation().equals(prior.address().reservation()) || !slot.target().equals(prior.target())
                || !slot.original().equals(prior.original())){
            if(lost!=null)throw lost;throw new IOException("Independent verification is not present on the original Meta slot");
        }
        return observed;
    }
    /** Verified private archive, not by itself an Iceberg publication or independent SDK attestation. */
    record Archived(IcebergMembershipStream.Original original,String checkpoint,Actor writer,Actor observer){}
    Archived archive(IcebergCatalogPublication.Retained candidate,IcebergOriginalWriteParent parent,
                     java.nio.file.Path approvedDrafts,long spoolLimit)throws IOException{
        // Re-bind the actual source parent, scope, and original foreground per-write owner.
        authority(candidate.plan(),parent);live.run();flow.requireLive();
        var base=reads.archive(write,admission,null,false,end,flow);var name=base.archive().orElseThrow();
        if(name.stage()!=0||spoolLimit<=0||approvedDrafts==null||!approvedDrafts.isAbsolute())throw denied();
        var root=approvedDrafts.toRealPath();if(!java.nio.file.Files.isDirectory(root)||!java.nio.file.Files.isWritable(root))throw denied();
        var file=java.nio.file.Files.createTempFile(root,"iceberg-original-members-",".pim1",
             java.nio.file.attribute.PosixFilePermissions.asFileAttribute(java.nio.file.attribute.PosixFilePermissions.fromString("rw-------")));
        try{
            long max=Math.min(IcebergMembershipStream.MAX_SDK_ARCHIVE_BYTES,spoolLimit);
            var sum=Sha256Digests.sha256();IcebergMembershipStream.Header header;
            try(var raw=java.nio.file.Files.newOutputStream(file,java.nio.file.StandardOpenOption.TRUNCATE_EXISTING);
                var digest=new java.security.DigestOutputStream(raw,sum);
                var out=new BufferedOutputStream(new OutputStream(){
                    long size;
                    @Override public void write(byte[] b,int off,int len)throws IOException{
                        if(len<0||size>max-len)throw new IOException("Original membership stream exceeds its qualified spool budget");
                        live.run();flow.requireLive();digest.write(b,off,len);size+=len;
                    }
                    @Override public void write(int b)throws IOException{write(new byte[]{(byte)b},0,1);}
                },65536)){
                header=IcebergMembershipStream.write(candidate,name.stableTable(),out);
            }
            long bytes=java.nio.file.Files.size(file);var sha=HexFormat.of().formatHex(sum.digest());
            var target=new TransferTarget(proofWriter.provider.storageType(),write.proofNamespace().providerScopeSha256(),name.key(),bytes,sha);
            if(!proofWriter.matches(target))throw denied();
            for(int n=0;n<8;n++){
                live.run();flow.requireLive();var v=reads.archive(write,admission,target,false,end,flow);var scope=v.archive().orElseThrow();
                if(!name.checkpoint().equals(scope.checkpoint())||!name.stableTable().equals(scope.stableTable())||!name.key().equals(scope.key()))throw denied();
                if(scope.stage()==1){control(v,new ReserveArchive(scope.checkpoint(),target));continue;}
                if(scope.stage()!=2)throw denied();var slot=v.slot().orElseThrow();
                if(!(slot.address() instanceof IcebergMembershipArchive)||!slot.target().equals(target))throw denied();
                switch(slot.phase()){
                    case RESERVED->{var stop=end.isBefore(v.validThrough())?end:v.validThrough();control(v,new StartSlot(slot.address(),slot.commitment(),stop.truncatedTo(ChronoUnit.MICROS)));}
                    case STARTED->{
                        var permit=enter(target,v,slot);var rel=target.objectKey().substring(proofWriter.location.baseKey().length()+1);
                        try(var input=java.nio.file.Files.newInputStream(file)){live.run();flow.requireLive();var exact=proofWriter.provider.putReservedRevision(proofWriter.location,
                             rel,input,bytes,"application/octet-stream",Duration.ofNanos(flow.remainingNanos()));acknowledge(permit,exact);}
                    }
                    case ADMITTED->throw new IOException("Original membership upload has no durable provider ACK; do not repeat it");
                    case ACKNOWLEDGED->confirmedByPeer(target,v);
                    case VERIFIED->{
                        var ns=write.proofNamespace();var nsp=new IcebergMembershipStream.Namespace(ns.rootUri(),ns.providerScopeSha256(),ns.exclusiveNamespaceSha256(),ns.signedPolicySha256(),ns.originalSignedPolicy().revision(),ns.originalSignedPolicy().contentSha256());
                        var o=slot.original().orElseThrow();
                        return new Archived(new IcebergMembershipStream.Original(header,nsp,o.revision(),o.contentSha256()),name.checkpoint(),v.actor(),v.peer());
                    }
                }
            }
            throw new IOException("Original membership upload has not reached independent verification");
        }finally{java.nio.file.Files.deleteIfExists(file);}
    }
    void finish(IcebergCatalogPublication.Retained retained,IcebergOriginalWriteParent parent,
            org.pangrova.protocol.catalog.IcebergOriginalWriteIntent intent,java.nio.file.Path drafts,long spoolLimit)throws IOException{
        var input=new org.pangrova.protocol.catalog.IcebergSdkReopen.Elected(ByteString.copyFrom(intent.writeOutputBinding()),intent.winners());
        input.require(write.writeOutputBindingSha256(),write.electedFragmentsSha256());
        var archived=archive(retained,parent,drafts,spoolLimit);
        var verified=reads.sdkSelection(write,admission,false,end,flow);var meta=retained.members().get(retained.metadataUri());
        if(!parent.metadata().revision().equals(verified.base().revision())||!parent.metadata().sha256().equals(verified.base().contentSha256())||meta==null||
            !verified.checkpoint().equals(archived.checkpoint())||!verified.archive().revision().equals(archived.original().proofObject())||
            !verified.archive().contentSha256().equals(archived.original().objectSha256())||!verified.next().revision().matchesLocation(retained.metadataUri(),meta.bytes())||
            !verified.next().revision().versionId().equals(meta.version())||!verified.next().contentSha256().equals(meta.sha256()))throw denied();
        var sdk=new SdkCandidate(retained.snapshot(),retained.sequence(),retained.members().size(),retained.digest(),meta.sha256(),
            org.pangrova.protocol.catalog.IcebergSdkReopen.closure(verified.archiveSlot(),write.electedFragmentsSha256(),write.writeOutputBindingSha256(),
                retained.snapshot(),retained.sequence(),retained.members().size(),retained.digest(),meta.sha256()));
        if(verified.proposed().isEmpty()){control(verified.source(),new SdkPreparationVote(false,verified.archiveSlot(),sdk));
            verified=reads.sdkSelection(write,admission,false,end,flow);}
        if(!verified.proposed().orElseThrow().candidate().equals(sdk))throw denied();if(verified.prepared())return;
        var r=verified.archive().revision();var target=new TransferTarget(r.provider(),r.scopeSha256(),r.objectKey(),r.sizeBytes(),verified.archive().contentSha256());
        IOException lost=null;try{peer.sdk(write,admission,target,verified,input,end,flow);}catch(IOException e){lost=e;}
        var observed=reads.sdkSelection(write,admission,false,end,flow);
        if(!observed.prepared()||!observed.proposed().equals(verified.proposed())||!observed.archive().equals(verified.archive())){
            if(lost!=null)throw lost;throw new IOException("Independent SDK preparation not observed in Meta");}
    }

    /** Installed on the separate proof observer only. No writer client or write capability is accepted here. */
    static void verify(Write w,ByteString admission,TransferTarget sdk,SourcePublicationAuthorityClient state,
           ManagedNativeSlotClient reads,Store proofRead,List<Store> dataRead,String incomingWriter,boolean checkpoint,boolean archive,Instant end,MetaCallDeadline flow,Runnable current)throws IOException{
        current.run();var v=archive?reads.archive(w,admission,sdk,true,end,flow):reads.read(w,admission,sdk,true,checkpoint,(o,n)->proofRead.page(o,n,flow,current),end,flow);var slot=v.slot().orElseThrow();
        if(slot.phase()!=Phase.ACKNOWLEDGED||!v.peer().certificateSha256().equals(incomingWriter)||v.actor().certificateSha256().equals(w.owner().coordinatorCertificate()))throw denied();
        var actual=slot.original().orElseThrow();var target=slot.target();
        ExactObjectRangeTransfer.StreamCheckpoint selected=()->{
            var latest=archive?reads.archive(w,admission,sdk,true,end,flow):reads.read(w,admission,sdk,true,checkpoint,(o,n)->proofRead.page(o,n,flow,current),end,flow);
            if(!latest.journal().equals(v.journal())||!latest.custody().equals(v.custody())||!latest.actor().equals(v.actor())
                    ||!latest.peer().equals(v.peer())||!latest.slot().equals(v.slot()))throw denied();
        };
        String digest;
        if(v.metadataObject()){
            if(!sdk.equals(target))throw denied();
            try(var table=MetaNativeTableRead.open(dataRead,w.identity())){
                digest=table.require(target).original(actual,OutputStream.nullOutputStream(),flow,current,selected);
            }
        }else{
            if(!proofRead.matches(target))throw denied();
            digest=proofRead.original(actual,OutputStream.nullOutputStream(),flow,current,selected);
        }
        current.run();flow.requireLive();
        persist(state,w,new NativeControl(v.journal(),v.custody(),v.actor(),new VerifySlot(slot.address(),slot.commitment(),actual,digest)),end,flow);
    }
    private static SecurityException denied(){return new SecurityException("Mismatched original native write, route or independent provider evidence");}
}
