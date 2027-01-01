package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.ProtectedLanceManifestContract;
import org.pangrova.protocol.meta.v1.*;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;
import java.io.*;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.stream.Collectors;

/** Detached original manifest-only Coordinator approval. Actual verification is
 * performed against both enrolled identities on one live MetaServer read. */
public final class LanceProtectedPreplan {
    private LanceProtectedPreplan() {}
    public static ByteString sign(ReadLanceDeclarationRequest source, WorkerProcessFence worker, DatasetScanPartitionsRequest unsigned,
            long enrollment,X509Certificate leaf,PrivateKey key) {
        var pin=ProtectedLanceManifestContract.require(unsigned,false);
        if(!source.hasProtectedSelection() || source.getProtectedSelection().hasWorkerPreplan()
                || source.getProtectedSelection().getSourceVersion()!=pin.version() || source.getAuthorizationRevision()!=pin.revision()
                || !source.getProtectedSelection().getQueryId().equals(unsigned.getProtectedManifestInput().getOriginalQueryId())
                || !source.getProtectedSelection().getOriginalAcceptanceSha256().equals(unsigned.getProtectedManifestInput().getOriginalAcceptanceSha256())
                || !source.getTenant().equals(unsigned.getSecurity().getTenantId()) || !source.getPrincipal().equals(unsigned.getSecurity().getPrincipal())
                || !source.getDatasetUri().equals(unsigned.getDatasetUri()) || source.getTableUuid().size()!=16
                || !source.getCatalog().equals(unsigned.getCatalog().getCatalogName()) || !source.getCatalogIncarnation().equals(unsigned.getCatalog().getCatalogIncarnationId())
                || source.getCatalogRevision()!=unsigned.getCatalog().getCatalogRevision() || enrollment<=0
                || !worker.hasIdentity() || worker.getGeneration()<=0 || worker.getFencingToken()<=0
                || !MetaWireCodec.decodeInstant(source.getAbsoluteDeadline()).equals(Instant.ofEpochMilli(unsigned.getDeadlineEpochMs())))throw denied();
        return signBound(false,source,worker,pin.bytes(),ProtectedLanceManifestContract.commandDigest(unsigned),enrollment,leaf,key);
    }
    static ByteString signBound(boolean scalar,ReadLanceDeclarationRequest source,WorkerProcessFence worker,ByteString compact,ByteString command,
            long enrollment,X509Certificate leaf,PrivateKey key) {
        try{
            var out=new ByteArrayOutputStream();var data=new DataOutputStream(out);boolean btree=scalar && org.pangrova.protocol.catalog.OrdinaryLanceScalarPin.decode(compact).ossBtree();
            data.writeInt(btree ? 0x4c424d31 : scalar ? 0x53505731 : 0x50505731);
            frame(data,source.toByteString());frame(data,worker.toByteString());frame(data,compact);
            command.writeTo(out);data.writeLong(enrollment);
            frame(data,ByteString.copyFrom(leaf.getEncoded()));
            var message=new ByteArrayOutputStream();message.write((btree ? "pangrova.lance-oss-btree-manifest.v1\0" : scalar?"pangrova.lance-ordinary-scalar-manifest.v1\0":"pangrova.lance-protected-manifest-preplan.v1\0").getBytes(StandardCharsets.US_ASCII));
            out.writeTo(message);ReadTaskApproval.appendSignature(data,message.toByteArray(),key);
            if(out.size()>3072)throw denied();return ByteString.copyFrom(out.toByteArray());
        }catch(IOException|java.security.GeneralSecurityException e){throw new IllegalStateException("Cannot sign protected metadata observation",e);}
    }
    /** Check all bytes against this process's fence before the dedicated mTLS read. No raw object client is returned. */
    public static Map<String,Integer> verify(MetaClient client,MetaRoute root,WorkerProcessFence actual,DatasetScanPartitionsRequest q,MetaCallDeadline workflow) {
        var pin=ProtectedLanceManifestContract.require(q,true);var original=q.getProtectedManifestInput();var raw=original.getCoordinatorApproval();
        try(var in=new DataInputStream(raw.newInput())){
            if(in.readInt()!=0x50505731)throw denied();
            var orig=read(in,4096);var request=ReadLanceDeclarationRequest.parseFrom(orig);
            var wireFence=read(in,1024);var fence=WorkerProcessFence.parseFrom(wireFence);
            var hash=ProtectedLanceManifestContract.commandDigest(q);
            if(!orig.equals(request.toByteString()) || !wireFence.equals(actual.toByteString()) || !fence.equals(actual)
                    || !read(in,125).equals(pin.bytes()) || !ByteString.copyFrom(in.readNBytes(32)).equals(hash)
                    || request.getProtectedSelection().hasWorkerPreplan() || !request.getProtectedSelection().getQueryId().equals(original.getOriginalQueryId())
                    || !request.getProtectedSelection().getOriginalAcceptanceSha256().equals(original.getOriginalAcceptanceSha256())
                    || !request.getTenant().equals(q.getSecurity().getTenantId()) || !request.getPrincipal().equals(q.getSecurity().getPrincipal())
                    || !request.getDatasetUri().equals(q.getDatasetUri()) || request.getTableUuid().size()!=16
                    || request.getProtectedSelection().getSourceVersion()!=pin.version() || request.getAuthorizationRevision()!=pin.revision()
                    || !request.getCatalog().equals(q.getCatalog().getCatalogName()) || !request.getCatalogIncarnation().equals(q.getCatalog().getCatalogIncarnationId())
                    || request.getCatalogRevision()!=q.getCatalog().getCatalogRevision())throw denied();
            var route=MetaWireCodec.decodeRoute(request.getRoute());
            var rootBinding=MetaWireCodec.encodeRoute(root);
            if(!request.getRoute().getClusterIncarnation().equals(rootBinding.getClusterIncarnation())
                    || !request.getRoute().getGroupId().equals(rootBinding.getGroupId()))throw denied();
            var deadline=Instant.ofEpochMilli(q.getDeadlineEpochMs());
            if(!MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()).equals(deadline))throw denied();
            var attested=request.toBuilder().setProtectedSelection(request.getProtectedSelection().toBuilder()
                    .setWorkerPreplan(LanceProtectedPreplanWorker.newBuilder().setSelectedWorker(actual).setOriginalPolicyPin(pin.bytes())
                            .setUnsignedCommandSha256(hash).setCoordinatorApproval(raw))).build();
            var name=new LanceDeclarationClient.Name(request.getTenant(),request.getPrincipal(),request.getAuthorizationRevision(),request.getCatalog(),
                    request.getCatalogIncarnation(),request.getCatalogRevision(),request.getSchema(),request.getTable());
            var selected=client.sourcePublicationAuthority(route).lanceDeclarations().protectedObservation(name,attested,pin.version(),deadline,workflow);
            var source=selected.policy().policy();var manifest=selected.manifest();
            if(!LanceProtectedTask.pin(selected,pin.revision()).equals(pin)
                    || !ObjectRevisionCodec.encode(manifest.revision()).equals(q.getRetainedManifest().getRevision())
                    || !source.schemaSha256().equals(java.util.HexFormat.of().formatHex(q.getPhysicalSchemaSha256().getDigest().toByteArray())))throw denied();
            return source.fields().stream().collect(Collectors.toUnmodifiableMap(LanceProtectedRead.Field::name,LanceProtectedRead.Field::id));
        }catch(IOException e){throw new SecurityException("Malformed protected Coordinator preplan",e);}
    }
    private static void frame(DataOutputStream out,ByteString bytes)throws IOException{
        if(bytes.isEmpty() || bytes.size()>4096)throw denied();out.writeShort(bytes.size());bytes.writeTo(out);
    }
    private static ByteString read(DataInputStream in,int max)throws IOException{
        int n=in.readUnsignedShort();if(n<1 || n>max)throw denied();byte[] bytes=new byte[n];in.readFully(bytes);return ByteString.copyFrom(bytes);
    }
    private static SecurityException denied(){return new SecurityException("Invalid protected manifest preplan");}
}
