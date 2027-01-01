package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import com.sun.net.httpserver.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.coordinator.transport.ShuffleTlsConfig;
import org.pangrova.metastore.api.ImmutableRootRef.*;
import org.pangrova.metastore.client.*;
import org.pangrova.protocol.meta.v1.*;
import org.pangrova.server.coordinator.http.endpoint.IndexSnapshotReferenceExchange;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.tls.PemMutualTls;

import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

/** Transport isolation and correlation, not an E2E SDK witness or a synthetic passing Meta publication. */
class MetaIndexSnapshotPeerTest {
    @Test void sendsOnlyKnownStartAfterBothPinsAndNeverAcceptsAnotherAcknowledgement(@TempDir Path dir)throws Exception {
        try(var ca=new TestTlsAuthority(dir)){
            var writer=ca.issue("ref-writer","localhost",false);var observer=ca.issue("ref-observer","localhost",false);
            String own=fingerprint(writer.certificateChain()),other=fingerprint(observer.certificateChain());
            var server=HttpsServer.create(new InetSocketAddress("127.0.0.1",0),0);
            var tls=PemMutualTls.context(observer.certificateChain(),observer.privateKey(),ca.root());
            server.setHttpsConfigurator(new HttpsConfigurator(tls){
                @Override public void configure(HttpsParameters p){var params=tls.getDefaultSSLParameters();params.setNeedClientAuth(true);p.setSSLParameters(params);}
            });
            var scope=new IndexAuthorityClient.Scope("tenant","principal",3,"lake","inc",4,"db","table");
            var original=fixture(own,other);var known=new IndexSnapshotReferenceExchange.Known(scope,original.id(),original.attempt(),original.startedAt());
            var calls=new AtomicInteger();
            server.createContext(IndexSnapshotReferenceExchange.PATH,exchange->{
                try(exchange){
                    var peer=((HttpsExchange)exchange).getSSLSession().getPeerCertificates()[0];
                    assertEquals(own,Sha256Digests.sha256Hex(peer.getEncoded()));assertEquals("Bearer scope-only",exchange.getRequestHeaders().getFirst("Authorization"));
                    byte[] body=exchange.getRequestBody().readAllBytes();assertEquals(known,IndexSnapshotReferenceExchange.Known.parse(body));
                    var value=new IndexSnapshotReferenceExchange.Confirmation(20,calls.incrementAndGet()==1?original.actual().originalSha256():"bc".repeat(32)).bytes();
                    exchange.getResponseHeaders().set("Content-Type",IndexSnapshotReferenceExchange.MEDIA);exchange.sendResponseHeaders(200,value.length);
                    exchange.getResponseBody().write(value);
                }catch(java.security.GeneralSecurityException e){throw new IOException(e);}
            });server.start();
            try{
                var endpoint=URI.create("https://localhost:"+server.getAddress().getPort()+IndexSnapshotReferenceExchange.PATH);
                var peer=new MetaIndexSnapshotPeer(endpoint,new ShuffleTlsConfig(writer.certificateChain(),writer.privateKey(),ca.root(),"localhost"),"scope-only");
                assertThrows(IOException.class,()->peer.verify(scope,fixture(own,"de".repeat(32)),budget()));
                assertEquals(0,calls.get(),"PKIX with the wrong enrolled observer must not transmit the request");
                var result=peer.verify(scope,original,budget());assertEquals(20,result.revision());assertEquals(original.actual(),result.observation());
                assertThrows(SecurityException.class,()->peer.verify(scope,original,budget()));
                var foreign=new MetaIndexSnapshotPeer(endpoint,new ShuffleTlsConfig(observer.certificateChain(),observer.privateKey(),ca.root(),"localhost"),"scope-only");
                assertThrows(SecurityException.class,()->foreign.verify(scope,original,budget()));assertEquals(2,calls.get());
                byte[] trailing=Arrays.copyOf(known.bytes(),known.bytes().length+1);
                assertThrows(IllegalArgumentException.class,()->IndexSnapshotReferenceExchange.Known.parse(trailing));
            }finally{server.stop(0);}
        }
    }
    private static MetaCallDeadline budget(){var max=Duration.ofSeconds(10);return MetaCallDeadline.start(MetaCallDeadline.absoluteAfter(max),max);}
    private static String fingerprint(Path pem)throws Exception {
        try(var in=Files.newInputStream(pem)){return Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509").generateCertificate(in).getEncoded());}
    }
    private static MetaIndexSnapshotRefTransfer.Acknowledged fixture(String writer,String observer){
        String root="s3://bucket/table",scope="af".repeat(32);var table=UUID.fromString("00000000-0000-0001-0000-000000000002");
        var id=new IndexAuthorityClient.Generation(UUID.fromString("00000000-0000-0001-0000-000000000003"),1);
        UUID operation=UUID.fromString("00000000-0000-0001-0000-000000000004"),attempt=UUID.fromString("00000000-0000-0001-0000-000000000005");
        var prior=new ObjectRef(new ExactObjectRevision(StorageType.S3,scope,"table/metadata/before.json","v1",31),"ad".repeat(32));
        var target=new ObjectTarget(new ExactObjectRevision.Target(StorageType.S3,scope,"table/metadata/"+operation+".metadata.json",44),"ab".repeat(32));
        var ack=new ObjectRef(target.target().acknowledged("v2"),target.contentSha256());
        var draft=new IndexSnapshotReference(true,operation,table,root,8,8,3,4,2,40,root+"/metadata/before.json",prior,"s3://bucket/"+target.target().objectKey(),target);
        var policy=new ObjectRef(new ExactObjectRevision(StorageType.S3,scope,"policy/origin","original",31),"ae".repeat(32));
        var base=new IndexReferenceObservation.Base(table,root,2,40,draft.previousUri(),prior,policy,
                new IndexReferenceObservation.Actor(writer,"11".repeat(32),1),new IndexReferenceObservation.Actor(observer,"22".repeat(32),2));
        var enrollment=CurrentCoordinatorEnrollment.newBuilder().setCertificateSha256(ByteString.copyFrom(HexFormat.of().parseHex(writer))).setEnrollmentRevision(1)
                .setIdentity(CoordinatorProcessIdentity.newBuilder().setCoordinatorId("writer").setIncarnation("original")).build();
        var original=IndexReferenceObservation.acknowledged(id,attempt,enrollment,draft,10,15,ack,base);
        return new MetaIndexSnapshotRefTransfer.Acknowledged(id,attempt,10,15,draft,base,original);
    }
}
