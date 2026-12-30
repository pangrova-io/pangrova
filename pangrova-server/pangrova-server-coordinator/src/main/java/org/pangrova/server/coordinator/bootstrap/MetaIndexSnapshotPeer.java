package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.transport.ShuffleTlsConfig;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.server.coordinator.http.endpoint.IndexSnapshotReferenceExchange;
import org.pangrova.transport.http.tls.PemMutualTls;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import java.io.*;
import java.net.*;
import java.nio.file.Files;
import java.security.cert.CertificateFactory;
import java.time.Duration;

/** One provisioned destination. Its address is not an authority: PKIX, HTTPS hostname and the independently selected leaf must all pass. */
final class MetaIndexSnapshotPeer {
    private final URI target;
    private final ShuffleTlsConfig tls;
    private final String bearer;
    MetaIndexSnapshotPeer(URI target, ShuffleTlsConfig tls,String bearer) {
        if(!"https".equals(target.getScheme()) || target.getHost()==null || target.getPort()<=0 || target.getPort()>65535
                ||target.getRawUserInfo()!=null||target.getRawQuery()!=null||target.getRawFragment()!=null
                ||!IndexSnapshotReferenceExchange.PATH.equals(target.getRawPath())||bearer==null||bearer.isBlank()
                ||bearer.indexOf('\r')>=0||bearer.indexOf('\n')>=0)throw new IllegalArgumentException("Invalid private index observer route");
        this.target=target;this.tls=java.util.Objects.requireNonNull(tls);this.bearer=bearer;
    }
    MetaIndexSnapshotRefTransfer.Verified verify(IndexAuthorityClient.Scope scope, MetaIndexSnapshotRefTransfer.Acknowledged original,MetaCallDeadline budget) throws IOException {
        try{return observe(scope,original,budget);}
        catch(IOException first){
            // Transport may have lost an accepted verification. Re-open only the identical, already-ACKed START.
            // Never retransmit the provider PUT, reserve another key, choose an alternative verifier, or bypass the deadline.
            if(budget.remainingNanos()<=0)throw first;
            try{return observe(scope,original,budget);}
            catch(IOException second){second.addSuppressed(first);throw second;}
        }
    }
    private MetaIndexSnapshotRefTransfer.Verified observe(IndexAuthorityClient.Scope scope,MetaIndexSnapshotRefTransfer.Acknowledged original,MetaCallDeadline budget) throws IOException {
        var expected=original.actual();var base=original.base();
        final SSLContext ctx;
        try(var pem=Files.newInputStream(tls.certificateChain())){
            var leaf=CertificateFactory.getInstance("X.509").generateCertificate(pem);
            if(!base.writer().certificate().equals(Sha256Digests.sha256Hex(leaf.getEncoded())))
                throw new SecurityException("Private transport is not the original qualified writer");
            ctx=SSLContext.getInstance("TLS");
            ctx.init(PemMutualTls.identity(tls.certificateChain(),tls.privateKey()),new TrustManager[]{base.observerTrust(tls.rootCa())},null);
        }catch(SecurityException e){throw e;}catch(Exception e){throw new IOException("Cannot establish the enrolled independent observer identity",e);}
        var known=new IndexSnapshotReferenceExchange.Known(scope,original.id(),original.attempt(),original.startedAt());
        byte[] request=known.bytes();
        var channel=(HttpsURLConnection)target.toURL().openConnection(Proxy.NO_PROXY);
        try{
            channel.setSSLSocketFactory(ctx.getSocketFactory());channel.setInstanceFollowRedirects(false);channel.setUseCaches(false);
            channel.setConnectTimeout(millis(budget));channel.setReadTimeout(millis(budget));channel.setRequestMethod("POST");
            channel.setRequestProperty("Authorization","Bearer "+bearer);channel.setRequestProperty("Content-Type",IndexSnapshotReferenceExchange.MEDIA);
            channel.setRequestProperty("Accept",IndexSnapshotReferenceExchange.MEDIA);channel.setDoOutput(true);channel.setFixedLengthStreamingMode(request.length);
            try(var out=channel.getOutputStream()){out.write(request);}
            if(channel.getResponseCode()!=200 || !IndexSnapshotReferenceExchange.MEDIA.equals(channel.getContentType())
                    ||channel.getContentLengthLong()>IndexSnapshotReferenceExchange.RESPONSE_SIZE)
                throw new IOException("Independent native observation unavailable");
            try(var in=channel.getInputStream()){
                var result=IndexSnapshotReferenceExchange.Confirmation.parse(in.readNBytes(IndexSnapshotReferenceExchange.RESPONSE_SIZE+1));
                if(result.verified()<=original.acknowledgedAt()||!result.digest().equals(expected.originalSha256()))
                    throw new SecurityException("Unexpected native reference confirmation");
                return new MetaIndexSnapshotRefTransfer.Verified(expected,result.verified());
            }
        }finally{channel.disconnect();}
    }
    private static int millis(MetaCallDeadline budget)throws java.net.SocketTimeoutException{
        long nanos=budget.remainingNanos();if(nanos<=0)throw new java.net.SocketTimeoutException("Private reference exchange expired");
        return (int)Math.max(1,Math.min(20_000,Duration.ofNanos(nanos).toMillis()));
    }
}
