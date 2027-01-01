package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.LanceScalarManifestContract;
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
public final class LanceScalarPreplan {
    private LanceScalarPreplan() {}
    public static ByteString sign(ReadLanceDeclarationRequest source, WorkerProcessFence worker, DatasetScanPartitionsRequest unsigned,
            long enrollment,X509Certificate leaf,PrivateKey key) {
        var pin=LanceScalarManifestContract.require(unsigned,false);
        if(!source.hasOrdinaryScalarSelection() || source.getOrdinaryScalarSelection().hasWorkerPreplan()
                || source.getOrdinaryScalarSelection().getSourceVersion()!=pin.version() || source.getAuthorizationRevision()!=pin.revision()
                || !source.getOrdinaryScalarSelection().getQueryId().equals(unsigned.getOrdinaryScalarManifest().getOriginalQueryId())
                || !source.getOrdinaryScalarSelection().getOriginalAcceptanceSha256().equals(unsigned.getOrdinaryScalarManifest().getOriginalAcceptanceSha256())
                || !source.getTenant().equals(unsigned.getSecurity().getTenantId()) || !source.getPrincipal().equals(unsigned.getSecurity().getPrincipal())
                || !source.getDatasetUri().equals(unsigned.getDatasetUri()) || source.getTableUuid().size()!=16
                || !source.getCatalog().equals(unsigned.getCatalog().getCatalogName()) || !source.getCatalogIncarnation().equals(unsigned.getCatalog().getCatalogIncarnationId())
                || source.getCatalogRevision()!=unsigned.getCatalog().getCatalogRevision() || enrollment<=0
                || !worker.hasIdentity() || worker.getGeneration()<=0 || worker.getFencingToken()<=0
                || !MetaWireCodec.decodeInstant(source.getAbsoluteDeadline()).equals(Instant.ofEpochMilli(unsigned.getDeadlineEpochMs())))throw denied();
        return LanceProtectedPreplan.signBound(true,source,worker,pin.bytes(),LanceScalarManifestContract.commandDigest(unsigned),enrollment,leaf,key);
    }
    /** Check all bytes against this process's fence before the dedicated mTLS read. No raw object client is returned. */
    public static ByteString verify(MetaClient client,MetaRoute root,WorkerProcessFence actual,DatasetScanPartitionsRequest q,MetaCallDeadline workflow) {
        var pin=LanceScalarManifestContract.require(q,true);var original=q.getOrdinaryScalarManifest();var raw=original.getCoordinatorApproval();
        try(var in=new DataInputStream(raw.newInput())){
            if(in.readInt()!=(pin.ossBtree() ? 0x4c424d31 : 0x53505731))throw denied();
            var orig=read(in,4096);var request=ReadLanceDeclarationRequest.parseFrom(orig);
            var wireFence=read(in,1024);var fence=WorkerProcessFence.parseFrom(wireFence);
            var hash=LanceScalarManifestContract.commandDigest(q);
            if(!orig.equals(request.toByteString()) || !wireFence.equals(actual.toByteString()) || !fence.equals(actual)
                    || !read(in,125).equals(pin.bytes()) || !ByteString.copyFrom(in.readNBytes(32)).equals(hash)
                    || request.getOrdinaryScalarSelection().hasWorkerPreplan() || !request.getOrdinaryScalarSelection().getQueryId().equals(original.getOriginalQueryId())
                    || !request.getOrdinaryScalarSelection().getOriginalAcceptanceSha256().equals(original.getOriginalAcceptanceSha256())
                    || !request.getTenant().equals(q.getSecurity().getTenantId()) || !request.getPrincipal().equals(q.getSecurity().getPrincipal())
                    || !request.getDatasetUri().equals(q.getDatasetUri()) || request.getTableUuid().size()!=16
                    || request.getOrdinaryScalarSelection().getSourceVersion()!=pin.version() || request.getAuthorizationRevision()!=pin.revision()
                    || !request.getCatalog().equals(q.getCatalog().getCatalogName()) || !request.getCatalogIncarnation().equals(q.getCatalog().getCatalogIncarnationId())
                    || request.getCatalogRevision()!=q.getCatalog().getCatalogRevision())throw denied();
            var route=MetaWireCodec.decodeRoute(request.getRoute());
            var rootBinding=MetaWireCodec.encodeRoute(root);
            if(!request.getRoute().getClusterIncarnation().equals(rootBinding.getClusterIncarnation())
                    || !request.getRoute().getGroupId().equals(rootBinding.getGroupId()))throw denied();
            var deadline=Instant.ofEpochMilli(q.getDeadlineEpochMs());
            if(!MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()).equals(deadline))throw denied();
            var attested=request.toBuilder().setOrdinaryScalarSelection(request.getOrdinaryScalarSelection().toBuilder()
                    .setWorkerPreplan(LanceScalarPreplanWorker.newBuilder().setSelectedWorker(actual).setOriginalScalarPin(pin.bytes())
                            .setUnsignedCommandSha256(hash).setCoordinatorApproval(raw))).build();
            var name=new LanceDeclarationClient.Name(request.getTenant(),request.getPrincipal(),request.getAuthorizationRevision(),request.getCatalog(),
                    request.getCatalogIncarnation(),request.getCatalogRevision(),request.getSchema(),request.getTable());
            var result=client.sourcePublicationAuthority(route).lanceDeclarations().scalarObservation(name,attested,deadline,workflow);
            if(!(result instanceof LanceScalarRead.Ordinary selected) || !selected.fragmentPin(pin.revision()).equals(pin)
                    || !ObjectRevisionCodec.encode(selected.manifest().revision()).equals(q.getRetainedManifest().getRevision())
                    || !selected.schemaSha256().equals(java.util.HexFormat.of().formatHex(q.getPhysicalSchemaSha256().getDigest().toByteArray())))throw denied();
            return pin.bytes();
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
