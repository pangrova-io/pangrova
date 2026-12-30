package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.transport.ShuffleTlsConfig;
import org.pangrova.metastore.client.*;
import org.pangrova.metastore.client.ManagedFormatIntentCodec.Write;
import org.pangrova.metastore.client.ManagedNativeSlotClient.Observation;
import org.pangrova.transport.http.tls.PemMutualTls;
import com.google.protobuf.ByteString;
import javax.net.ssl.*;
import java.io.*;
import java.net.*;
import java.nio.file.Files;
import java.security.cert.CertificateFactory;
import java.time.*;

/** One configured mTLS destination. The peer certificate is independently selected at the actual ACK. */
final class MetaNativeSlotPeer implements MetaNativeOriginalSlots.Peer {
    private final URI endpoint;private final ShuffleTlsConfig tls;private final String bearer;
    MetaNativeSlotPeer(URI endpoint,ShuffleTlsConfig tls,String bearer){
        if(!"https".equals(endpoint.getScheme())||endpoint.getHost()==null||endpoint.getRawUserInfo()!=null||endpoint.getRawQuery()!=null
                ||endpoint.getRawFragment()!=null||endpoint.getPort()<=0||endpoint.getPort()>65535||!ManagedNativeSlotLocator.PATH.equals(endpoint.getRawPath())
                ||bearer==null||bearer.isBlank()||bearer.indexOf('\r')!=-1||bearer.indexOf('\n')!=-1)throw new IllegalArgumentException("Invalid managed native verifier address");
        this.endpoint=endpoint;this.tls=java.util.Objects.requireNonNull(tls);this.bearer=bearer;
    }
    @Override public void verify(Write w,ByteString admission,TransferTarget target,Observation ack,Instant end,MetaCallDeadline flow)throws IOException{
        var slot=ack.slot().orElseThrow();
        if(slot.phase()!=ManagedNativeSlotClient.Phase.ACKNOWLEDGED||!ack.actor().certificateSha256().equals(w.owner().coordinatorCertificate()))throw new SecurityException("Not this writer's acknowledged native effect");
        send(w,admission,target,ack,end,flow,ack.checkpoint().isPresent(),ack.archive().isPresent(),null);
    }
    @Override public void sdk(Write w,ByteString admission,TransferTarget target,ManagedNativeSlotClient.SdkSelection cut,
            org.pangrova.protocol.catalog.IcebergSdkReopen.Elected original,Instant end,MetaCallDeadline flow)throws IOException{
        if(cut.proposed().isEmpty()||cut.prepared()||!cut.source().actor().certificateSha256().equals(w.owner().coordinatorCertificate()))throw new SecurityException("No selected SDK writer vote");
        send(w,admission,target,cut.source(),end,flow,false,true,original);
    }
    private void send(Write w,ByteString admission,TransferTarget target,Observation ack,Instant end,MetaCallDeadline flow,boolean checkpoint,boolean archive,
            org.pangrova.protocol.catalog.IcebergSdkReopen.Elected input)throws IOException{
        final SSLContext context;
        try(var in=Files.newInputStream(tls.certificateChain())){
            var leaf=CertificateFactory.getInstance("X.509").generateCertificate(in);
            if(!ack.actor().certificateSha256().equals(Sha256Digests.sha256Hex(leaf.getEncoded())))throw new SecurityException("Native writer identity mismatch");
            context=SSLContext.getInstance("TLS");
            context.init(PemMutualTls.identity(tls.certificateChain(),tls.privateKey()),new TrustManager[]{ack.peerTrust(tls.rootCa())},null);
        }catch(SecurityException e){throw e;}catch(Exception e){throw new IOException("Missing original native peer identity",e);}
        var request=new ManagedNativeSlotLocator(w,admission,target,end.truncatedTo(java.time.temporal.ChronoUnit.MICROS),checkpoint,archive).bytes();
        var channel=(HttpsURLConnection)endpoint.toURL().openConnection(Proxy.NO_PROXY);
        try{
            channel.setSSLSocketFactory(context.getSocketFactory());channel.setInstanceFollowRedirects(false);channel.setUseCaches(false);
            channel.setRequestMethod("POST");channel.setConnectTimeout(millis(flow));channel.setReadTimeout(millis(flow));channel.setDoOutput(true);
            channel.setRequestProperty("Authorization","Bearer "+bearer);channel.setRequestProperty("Content-Type",input==null?ManagedNativeSlotLocator.MEDIA:ManagedNativeSdkMessage.MEDIA);
            channel.setFixedLengthStreamingMode(input==null?request.length:ManagedNativeSdkMessage.size(request,input));
            try(var out=new DataOutputStream(channel.getOutputStream())){if(input==null)out.write(request);else ManagedNativeSdkMessage.write(out,request,input,flow::requireLive);}
            if(channel.getResponseCode()!=204)throw new IOException("Independent native observer did not confirm a completed read");
            flow.requireLive();
        }finally{channel.disconnect();}
    }
    private static int millis(MetaCallDeadline f){return (int)Math.max(1,Math.min(20_000,Duration.ofNanos(f.remainingNanos()).toMillis()));}
}
