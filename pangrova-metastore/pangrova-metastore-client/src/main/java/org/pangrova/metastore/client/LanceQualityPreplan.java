package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.LanceQualityManifestContract;
import org.pangrova.protocol.catalog.LanceQualityPin;
import org.pangrova.protocol.meta.v1.*;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.HexFormat;

/** Exact metadata-only preplan for an already admitted borrowed quality child. */
public final class LanceQualityPreplan {
    private LanceQualityPreplan() {}

    public static ByteString sign(ReadLanceDeclarationRequest source, WorkerProcessFence worker,
            DatasetScanPartitionsRequest unsigned, long enrollment, X509Certificate leaf, PrivateKey key) {
        var pin=LanceQualityManifestContract.require(unsigned,false);
        requireSource(source,unsigned,pin);
        if (enrollment<=0 || !worker.hasIdentity() || worker.getGeneration()<=0 || worker.getFencingToken()<=0)throw denied();
        try {
            var bytes=new ByteArrayOutputStream();var data=new DataOutputStream(bytes);
            data.writeInt(0x4c515731);
            frame(data,source.toByteString());frame(data,worker.toByteString());frame(data,pin.bytes());
            LanceQualityManifestContract.commandDigest(unsigned).writeTo(data);data.writeLong(enrollment);
            frame(data,ByteString.copyFrom(leaf.getEncoded()));
            var message=new ByteArrayOutputStream();
            message.write("pangrova.lance-quality-manifest-preplan.v1\0".getBytes(StandardCharsets.US_ASCII));
            bytes.writeTo(message);ReadTaskApproval.appendSignature(data,message.toByteArray(),key);
            if(bytes.size()>3072)throw denied();return ByteString.copyFrom(bytes.toByteArray());
        } catch(IOException|java.security.GeneralSecurityException e){throw new IllegalStateException("Cannot sign original quality preplan",e);}
    }

    public static ByteString verify(MetaClient client,MetaRoute root,WorkerProcessFence actual,
            DatasetScanPartitionsRequest request,MetaCallDeadline workflow) {
        var pin=LanceQualityManifestContract.require(request,true);
        var raw=request.getQualityManifest().getCoordinatorApproval();
        try(var in=new DataInputStream(raw.newInput())){
            if(in.readInt()!=0x4c515731)throw denied();
            var sourceBytes=read(in,4096);var source=ReadLanceDeclarationRequest.parseFrom(sourceBytes);
            var fence=read(in,1024);var hash=LanceQualityManifestContract.commandDigest(request);
            if(!sourceBytes.equals(source.toByteString()) || !fence.equals(actual.toByteString())
                    || !read(in,125).equals(pin.bytes()) || !ByteString.copyFrom(in.readNBytes(32)).equals(hash))throw denied();
            requireSource(source,request,pin);
            var rootWire=MetaWireCodec.encodeRoute(root);
            if(!source.getRoute().getClusterIncarnation().equals(rootWire.getClusterIncarnation())
                    || !source.getRoute().getGroupId().equals(rootWire.getGroupId()))throw denied();
            var attested=source.toBuilder().setQualitySelection(source.getQualitySelection().toBuilder()
                    .setWorkerPreplan(LanceScalarPreplanWorker.newBuilder().setSelectedWorker(actual)
                            .setOriginalScalarPin(pin.bytes()).setUnsignedCommandSha256(hash).setCoordinatorApproval(raw))).build();
            var current=client.sourcePublicationAuthority(MetaWireCodec.decodeRoute(source.getRoute())).lanceDeclarations()
                    .qualityObservation(attested,Instant.ofEpochMilli(request.getDeadlineEpochMs()),workflow);
            var parent=current.parent().orElseThrow(LanceQualityPreplan::denied);
            if(current.version()!=pin.version() || current.revision()!=pin.headRevision()
                    || !parent.fingerprint().equals(pin.fingerprint()) || !parent.manifest().sha256().equals(pin.manifest())
                    || !ObjectRevisionCodec.encode(parent.manifest().revision()).equals(request.getRetainedManifest().getRevision())
                    || !current.schema().equals(request.getPhysicalSchemaSha256().getDigest()))throw denied();
            return pin.bytes();
        }catch(IOException e){throw new SecurityException("Malformed original quality preplan",e);}
    }

    private static void requireSource(ReadLanceDeclarationRequest q,DatasetScanPartitionsRequest request,LanceQualityPin pin){
        var s=q.getQualitySelection();var original=request.getQualityManifest();
        if(!q.hasQualitySelection() || s.hasWorkerPreplan() || !s.getOriginalPreflight().isEmpty() || s.getPinRevision()<=0
                || !HexFormat.of().formatHex(s.getPinSha256().toByteArray()).equals(pin.originalPin())
                || q.getAuthorizationRevision()!=pin.revision() || q.getTableUuid().size()!=16
                || !q.getTenant().equals(request.getSecurity().getTenantId()) || !q.getPrincipal().equals(request.getSecurity().getPrincipal())
                || !q.getDatasetUri().equals(request.getDatasetUri()) || !q.getCatalog().equals(request.getCatalog().getCatalogName())
                || !q.getCatalogIncarnation().equals(request.getCatalog().getCatalogIncarnationId())
                || q.getCatalogRevision()!=request.getCatalog().getCatalogRevision()
                || !MetaWireCodec.decodeInstant(q.getAbsoluteDeadline()).equals(Instant.ofEpochMilli(request.getDeadlineEpochMs())))throw denied();
        // Meta reopens the complete canonical intent; also bind the two visible child fields on the native request.
        try(var in=new DataInputStream(s.getCanonicalIntent().newInput())){
            for(int i=0;i<3;i++)read(in,1024);
            in.readLong();in.readNBytes(32);in.readLong();
            if(!ByteString.copyFrom(in.readNBytes(32)).equals(original.getOriginalParentAcceptanceSha256()))throw denied();
            for(int i=0;i<2;i++)read(in,1024);
            if(in.readLong()!=pin.revision())throw denied();
            for(int i=0;i<7;i++)read(in,8192);
            in.readLong();in.readLong();in.readNBytes(32);
            if(in.readLong()!=pin.version() || !read(in,128).toStringUtf8().equals(original.getOriginalChildId()))throw denied();
        }catch(IOException e){throw denied();}
    }

    private static void frame(DataOutputStream out,ByteString bytes)throws IOException{
        if(bytes.isEmpty() || bytes.size()>4096)throw denied();out.writeShort(bytes.size());bytes.writeTo(out);
    }
    private static ByteString read(DataInputStream in,int max)throws IOException{
        int n=in.readUnsignedShort();if(n<1||n>max)throw denied();byte[] bytes=new byte[n];in.readFully(bytes);return ByteString.copyFrom(bytes);
    }
    private static SecurityException denied(){return new SecurityException("Different original quality manifest admission");}
}
