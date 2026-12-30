package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;

import java.io.*;
import java.security.*;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;

/** Runs only inside the original isolated test bootstrap operator. No signing key leaves it.
 * Only an independent, boot-pinned, measured release and the one actually enrolled coordinator
 * can receive a time-bounded grant for the namespace fixed before the cluster exists. */
final class LiveRetirementProvision {
    final String coordinator,tenant;
    private final String root;
    private final byte[] release;
    private KeyPair operator;
    private String policy;
    private boolean issued;
    LiveRetirementProvision(String coordinator,String tenant,String root,String signer) {
        if(coordinator.isBlank()||!tenant.equals("spec-process-tenant")||!root.matches("s3://[a-z0-9][a-z0-9-]{1,61}[a-z0-9]/warehouse/indexes")
                ||!signer.matches("[a-f0-9]{64}"))throw new IllegalArgumentException("Invalid scoped retirement test deployment");
        this.coordinator=coordinator;this.tenant=tenant;this.root=root;release=HexFormat.of().parseHex(signer);
    }
    byte[] signerPin(){return Sha256Digests.sha256().digest(release);}
    void installOriginalOperator(SourceBootstrapCodec.SourcePolicy source,KeyPair keys){
        if(operator!=null||!Arrays.equals(source.nativeReleaseSignerSha256(),signerPin()))throw new IllegalStateException("Unpinned Native retirement role");
        this.policy=HexFormat.of().formatHex(source.commitment());this.operator=keys;
    }
    void issueOriginal(MetaRoute source,CurrentCoordinatorEnrollment holder,DataInputStream in,DataOutputStream out)throws Exception{
        if(issued||operator==null||!holder.hasIdentity()||!holder.getIdentity().getCoordinatorId().equals(coordinator)
                ||holder.getEnrollmentRevision()<=0||holder.getCertificateSha256().size()!=32)throw new IOException("Unqualified retirement operator request");
        String configuration=in.readUTF();if(!configuration.matches("[0-9a-f]{64}"))throw new IOException("Invalid retirement configuration");
        int length=in.readUnsignedShort();if(length==0||length>4096)throw new IOException("Unbounded exact retirement release");
        byte[] body=new byte[length],sig=new byte[64];in.readFully(body);in.readFully(sig);
        var der=HexFormat.of().parseHex("302a300506032b6570032100"+"00".repeat(32));System.arraycopy(release,0,der,12,32);
        var verifier=Signature.getInstance("Ed25519");verifier.initVerify(KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(der)));
        verifier.update(body);if(!verifier.verify(sig))throw new GeneralSecurityException("Unverified original Native retirement release");
        String acceptance=originalAcceptance(body,configuration);
        var start=Instant.now().truncatedTo(ChronoUnit.MICROS);var end=start.plusSeconds(600);
        var encoded=operator.getPublic().getEncoded();var pub=ByteString.copyFrom(encoded,encoded.length-32,32);
        var d=new NativeIndexRetirementDelegate(MetaWireCodec.encodeRoute(source),policy,tenant,root,configuration,coordinator,
                holder.getIdentity().getIncarnation(),HexFormat.of().formatHex(holder.getCertificateSha256().toByteArray()),holder.getEnrollmentRevision(),start,end,
                pub,ByteString.copyFrom(new byte[64]),ByteString.copyFrom(release),ByteString.copyFrom(body),ByteString.copyFrom(sig),acceptance);
        var signer=Signature.getInstance("Ed25519");signer.initSign(operator.getPrivate());signer.update(d.operatorBody());
        byte[] result=signer.sign();issued=true;operator=null;
        for(String v:List.of(d.policy(),d.tenant(),d.root(),d.configuration(),d.coordinator(),d.incarnation(),d.certificate(),Long.toString(d.enrollment()),
                d.start().toString(),d.end().toString(),Base64.getEncoder().encodeToString(pub.toByteArray()),Base64.getEncoder().encodeToString(result)))out.writeUTF(v);
    }
    private static String originalAcceptance(byte[] body,String configuration)throws IOException{
        var in=new DataInputStream(new ByteArrayInputStream(body));
        if(!"pangrova-independent-role-acceptance-v1".equals(in.readUTF())||!"NATIVE_INDEX_EXACT_RETIREMENT".equals(in.readUTF()))
            throw new IOException("Wrong retirement evidence purpose");
        // 5 original release coordinates, including the installed source commit, then the actual measured role artifacts.
        for(int i=0;i<5;i++)if(in.readUTF().isBlank())throw new IOException("Missing installed release coordinates");
        for(int i=0;i<4;i++)if(!in.readUTF().matches("[0-9a-f]{64}"))throw new IOException("Missing original artifact measurement");
        if(!"private-replay".equals(in.readUTF()))throw new IOException("Not the original independently measured acceptance");
        String acceptance=in.readUTF();if(!acceptance.matches("[0-9a-f]{64}")||in.readInt()!=1
                ||!("NATIVE_INDEX:EXACT_RETIREMENT_V1:"+configuration).equals(in.readUTF())||in.read()!=-1)throw new IOException("Foreign scoped retirement release");
        return acceptance;
    }
}
