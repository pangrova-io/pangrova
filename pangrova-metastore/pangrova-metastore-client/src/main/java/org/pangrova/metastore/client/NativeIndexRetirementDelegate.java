package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.*;

/** A deployment may only present its already signed, tenant-scoped, enrolled exact-retirement delegation.
 * This type does not sign, issue or infer a delegation, grant storage credentials, or select an object. */
public record NativeIndexRetirementDelegate(ReadRoute route,String policy,String tenant,String root,String configuration,
        String coordinator,String incarnation,String certificate,long enrollment,Instant start,Instant end,
        ByteString operatorKey,ByteString operatorSignature,ByteString releaseKey,ByteString releaseBody,
        ByteString releaseSignature,String acceptance) {
    public NativeIndexRetirementDelegate {
        if(!route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))
                ||route.getClusterIncarnation().isEmpty()||route.getGroupId().isEmpty()||route.getOwnerEpoch()==0
                ||route.getDirectoryRevision()==0||route.getAuthorityEpoch()==0||enrollment<=0||!start.isBefore(end)
                ||Duration.between(start,end).compareTo(Duration.ofHours(24))>0||start.getNano()%1000!=0||end.getNano()%1000!=0
                ||operatorKey.size()!=32||releaseKey.size()!=32||operatorKey.equals(releaseKey)
                ||operatorSignature.size()!=64||releaseSignature.size()!=64||releaseBody.isEmpty()||releaseBody.size()>4096)
            throw new IllegalArgumentException("Invalid exact Native retirement delegation");
        for(String h:new String[]{policy,configuration,certificate,acceptance})digestBytes(h);
    }
    public void require(ReadRoute current,CurrentCoordinatorEnrollment h,String owner,Instant deadline){
        if(!route.equals(current)||!tenant.equals(owner)||!h.hasIdentity()||!h.getIdentity().getCoordinatorId().equals(coordinator)
                ||!h.getIdentity().getIncarnation().equals(incarnation)||h.getEnrollmentRevision()!=enrollment
                ||!h.getCertificateSha256().equals(ByteString.copyFrom(digestBytes(certificate)))||Instant.now().isBefore(start)
                ||!Instant.now().isBefore(end)||deadline.isAfter(end))
            throw new IllegalArgumentException("Exact retirement role differs from the current Meta holder");
    }
    private void prefix(DataOutputStream out)throws IOException{
        frame(out,route.getClusterIncarnation().toByteArray());frame(out,route.getGroupId().toByteArray());frame(out,route.getScopeId().toByteArray());
        out.writeLong(route.getOwnerEpoch());out.writeLong(route.getDirectoryRevision());out.writeLong(route.getAuthorityEpoch());
        out.write(digestBytes(policy));text(out,tenant,256);text(out,root,4096);out.write(digestBytes(configuration));
        text(out,coordinator,512);text(out,incarnation,256);certificateBytes(out);
    }
    private void certificateBytes(DataOutputStream out)throws IOException{out.write(digestBytes(certificate));}
    private void bounds(DataOutputStream out)throws IOException{
        out.writeLong(enrollment);out.writeLong(start.getEpochSecond());out.writeInt(start.getNano());out.writeLong(end.getEpochSecond());out.writeInt(end.getNano());
    }
    /** Canonical bytes reviewed and signed offline by the independently pinned operator. */
    public byte[] operatorBody(){
        return encode(out->{out.write(ascii("PANGROVA-NATIVE-INDEX-EXACT-RETIREMENT-DELEGATE-V17\0"));prefix(out);
            operatorKey.writeTo(out);bounds(out);out.write(digestBytes(acceptance));out.write(Sha256Digests.sha256().digest(releaseBody.toByteArray()));});
    }
    void append(DataOutputStream out)throws IOException{
        prefix(out);bounds(out);operatorKey.writeTo(out);operatorSignature.writeTo(out);releaseKey.writeTo(out);
        frame(out,releaseBody.toByteArray());releaseSignature.writeTo(out);
    }
}
