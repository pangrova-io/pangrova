package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.metastore.client.*;
import org.pangrova.metastore.client.ManagedFormatIntentCodec.*;
import org.pangrova.protocol.catalog.*;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import java.io.*;
import java.net.URI;
import java.time.Instant;
import java.util.*;

/** Receives only the real elected fragment projection AFTER the mTLS peer and table-scoped Meta writer vote are verified. */
final class MetaNativeSdkObserver {
    private MetaNativeSdkObserver(){}
    static void verify(ManagedNativeSlotLocator call,String writer,DataInputStream raw,CoordinatorMetaRuntime runtime,
            MetaNativeOriginalSlots.Store proof,List<MetaNativeOriginalSlots.Store> data,PluginConnectorHandleFactory plugins,
            Instant end,MetaCallDeadline flow)throws IOException{
        Objects.requireNonNull(plugins);var w=call.write();var t=w.identity();var read=runtime.metadataScope().nativeSlots();
        var cut=read.sdkSelection(w,call.admission(),true,end,flow);var original=cut.proposed().orElseThrow();
        if(!cut.source().peer().certificateSha256().equals(writer)||!w.owner().coordinatorCertificate().equals(writer)||cut.prepared())throw denied();
        call.sdk().requireMatches(cut.archive(),64L*1024*1024*1024);
        // Scope and original are reselected before provider reads and while actual versioned ranges stream.
        Runnable live=()->{runtime.requireLive();flow.requireLive();};
        Runnable current=()->{live.run();try{var now=read.sdkSelection(w,call.admission(),true,end,flow);
            if(!same(cut,now))throw denied();}catch(IOException e){throw new UncheckedIOException(e);}};
        var body=ManagedNativeSdkMessage.input(raw,live);body.require(w.writeOutputBindingSha256(),w.electedFragmentsSha256());current.run();
        var provider=StorageObjectScope.requireRemoteProvider(t.tableRoot());
        var scope=new CatalogObjectMembership.Scope(t.storageNamespaceSha256(),t.tableRoot());
        var plan=new CatalogWriteObjectReservation.Plan(w.owner().anchor().executionId(),w.fingerprint(),new SourceCatalogDeployment(t.catalog(),
                t.deploymentIncarnation(),t.deploymentRevision()),t.tenant(),t.schema(),t.table(),t.tableUuid(),t.tableUuid(),
                cut.parent().map(ManagedNativeSlotClient.ParentArchive::snapshot).orElse(-1L),provider,scope);
        var ns=w.proofNamespace();var nsp=new IcebergMembershipStream.Namespace(ns.rootUri(),ns.providerScopeSha256(),ns.exclusiveNamespaceSha256(),
            ns.signedPolicySha256(),ns.originalSignedPolicy().revision(),ns.originalSignedPolicy().contentSha256());
        var v=original.candidate();
        var members=roster(scope,cut.stableTable(),w.fingerprint(),v.snapshot(),v.sequence(),v.membership(),v.members(),cut.archive(),nsp,proof,flow,current);
        Map<String,CatalogObjectMembership.Receipt> previous=Map.of();
        if(cut.parent().isPresent()){var p=cut.parent().orElseThrow();previous=roster(scope,cut.stableTable(),p.fingerprint(),p.snapshot(),p.sequence(),p.membership(),
                p.members(),p.proof(),nsp,proof,flow,current);}
        var base=receipt(t.tableRoot(),cut.base());var next=receipt(t.tableRoot(),cut.next());
        var input=new IcebergSdkReopen.Input(plan,cut.privateRefresh(),w.electedFragmentsSha256(),w.writeOutputBindingSha256(),body,base,
            cut.parent().map(ManagedNativeSlotClient.ParentArchive::sequence).orElse(0L),previous,next,members);
        var winners=IcebergAppendWinner.receipts(plan,IcebergIssuedWrite.originalOutputHandleSha256(body.binding().toByteArray()),
            body.fragments().stream().map(com.google.protobuf.ByteString::toByteArray).toList());
        IcebergAppendWinner.requireOriginals(winners,members);
        for(var file:winners.values()) {var exact=object(plan,file);route(data,exact).original(exact,OutputStream.nullOutputStream(),flow,live,current::run);}
        try(var registration=plugins.acquireService("iceberg",IcebergOriginalSdkWriteFormat.class).orElseThrow(()->denied())){
            IcebergCatalogPublication.Evidence reopened;
            try{reopened=registration.call(format->{try{return format.reopenOriginalSdk(input,(file,max)->{
                        var exact=object(plan,file);return bytes(route(data,exact),exact,max,flow,current);},current);
                    }catch(IOException e){throw new UncheckedIOException(e);}});}
            catch(UncheckedIOException e){throw e.getCause();}
            long count=reopened.selected().size();String closure=IcebergSdkReopen.closure(cut.archiveSlot(),w.electedFragmentsSha256(),w.writeOutputBindingSha256(),
                   reopened.snapshotId(),reopened.sequence(),count,reopened.membershipDigest(),next.sha256());
            var evidence=new SdkCandidate(reopened.snapshotId(),reopened.sequence(),count,reopened.membershipDigest(),next.sha256(),closure);
            if(!v.equals(evidence))throw denied();current.run();
            var source=read.sdkSelection(w,call.admission(),true,end,flow);if(!same(source,cut))throw denied();
            MetaNativeOriginalSlots.persist(runtime.sourcePublicationAuthority(),w,new NativeControl(source.source().journal(),source.source().custody(),
                source.source().actor(),new SdkPreparationVote(true,original.commitment(),evidence)),end,flow);
        }
    }
    private static boolean same(ManagedNativeSlotClient.SdkSelection a,ManagedNativeSlotClient.SdkSelection b){
        return a.privateRefresh()==b.privateRefresh()&&a.prepared()==b.prepared()&&a.source().journal().equals(b.source().journal())
            &&a.source().actor().equals(b.source().actor())&&a.source().peer().equals(b.source().peer())&&a.archiveSlot().equals(b.archiveSlot())
            &&a.proposed().equals(b.proposed())&&a.next().equals(b.next())&&a.base().equals(b.base())&&a.parent().equals(b.parent())&&a.archive().equals(b.archive());
    }
    private static Map<String,CatalogObjectMembership.Receipt> roster(CatalogObjectMembership.Scope scope,String stable,String fp,
            long snapshot,long sequence,String membership,long count,TransferObject archive,IcebergMembershipStream.Namespace nsp,
            MetaNativeOriginalSlots.Store proof,MetaCallDeadline flow,Runnable current)throws IOException{
        var select=new IcebergMembershipStream.SnapshotArchive(scope,stable,fp,snapshot,membership,count,nsp,archive.revision(),archive.contentSha256());
        // Same bound as the existing authorized official SDK parent-materialization path.
        var in=new ByteArrayInputStream(bytes(proof,archive,IcebergMembershipStream.MAX_SDK_ARCHIVE_BYTES,flow,current));
        return IcebergMembershipStream.original(select,archive.revision(),sequence,in,current);
    }
    private static byte[] bytes(MetaNativeOriginalSlots.Store route,TransferObject exact,long max,MetaCallDeadline flow,Runnable current)throws IOException{
        long n=exact.revision().sizeBytes();if(n<1||n>max||n>Integer.MAX_VALUE-8)throw denied();
        var out=new ByteArrayOutputStream((int)n);route.original(exact,out,flow,current,current::run);return out.toByteArray();
    }
    private static CatalogObjectMembership.Receipt receipt(String tableRoot,TransferObject o){
        var root=URI.create(tableRoot);var r=o.revision();String uri=root.getScheme()+"://"+root.getRawAuthority()+"/"+r.objectKey();
        if(!r.matchesLocation(uri,r.sizeBytes()))throw denied();return new CatalogObjectMembership.Receipt(r.scopeSha256(),uri,r.versionId(),r.sizeBytes(),o.contentSha256());
    }
    private static TransferObject object(CatalogWriteObjectReservation.Plan p,CatalogObjectMembership.Receipt f){
        StorageObjectScope.object(p.provider().name().toLowerCase(Locale.ROOT),p.scope().tableRoot(),f.uri());return new TransferObject(new ExactObjectRevision(p.provider(),f.namespaceId(),
                URI.create(f.uri()).getRawPath().substring(1),f.version(),f.bytes()),f.sha256());
    }
    private static MetaNativeOriginalSlots.Store route(List<MetaNativeOriginalSlots.Store> stores,TransferObject o){
        var r=o.revision();var target=new TransferTarget(r.provider(),r.scopeSha256(),r.objectKey(),r.sizeBytes(),o.contentSha256());
        var routes=stores.stream().filter(s->s.matches(target)).toList();if(routes.size()!=1)throw denied();return routes.get(0);
    }
    private static SecurityException denied(){return new SecurityException("Independent SDK source, registered role or selected original differs");}
}
