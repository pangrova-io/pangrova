package org.pangrova.server.coordinator.bootstrap;

import static org.junit.jupiter.api.Assertions.*;
import static org.pangrova.metastore.client.ManagedFormatIntentCodec.*;
import com.google.protobuf.ByteString;
import com.sun.net.httpserver.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.coordinator.transport.ShuffleTlsConfig;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.*;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.tls.PemMutualTls;
import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.security.cert.CertificateFactory;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/** Real two-role mutual TLS and bounded locator contract; never a substitute for a provider run. */
class MetaNativeSlotPeerTest {
    private static final ByteString OP=ByteString.copyFrom(new byte[32]);
    private static final TransferTarget SDK=new TransferTarget(StorageType.S3,"07".repeat(32),"db/t/metadata/test.json",42,"a8".repeat(32));
    private static Write write(String leaf){
        var id=new Identity("tenant","native","db","t","inc",1,UUID.fromString("04040404-0404-0404-0404-040404040404"),
                "s3://bucket/db/t",SDK.scopeSha256(),ByteString.copyFromUtf8("original-sdk"));
        var policy=new ObjectRef(new ExactObjectRevision(StorageType.S3,"5a".repeat(32),"private/native-proof/native-policy/original.bin","v1",14),"5d".repeat(32));
        var ns=new Namespace("s3://control/private/native-proof","5a".repeat(32),"5c".repeat(32),"5b".repeat(32),policy);
        var owner=new SourceCatalogIntentCodec.DdlOwner(new ExecutionAnchor("query","coordinator","inc",1,Instant.ofEpochSecond(1),Instant.ofEpochSecond(100)),
                leaf,1);
        return new Write(Format.ICEBERG,id,ns,owner,"writer","08".repeat(32),"09".repeat(32),"0a".repeat(32),"0b".repeat(32),
                "0c".repeat(32),"0d".repeat(32),"0e".repeat(32),"0f".repeat(32),1);
    }
    private static ManagedNativeSlotClient.Observation ack(String writer,String observer,Instant end){
        var slot=new ManagedNativeSlotClient.Slot(new GlobalNamePage(new UUID(1,1),"ee".repeat(32)),"cc".repeat(32),SDK,
                ManagedNativeSlotClient.Phase.ACKNOWLEDGED,Optional.empty(),Optional.empty(),Optional.empty(),Optional.empty());
        return new ManagedNativeSlotClient.Observation("aa".repeat(32),"ee".repeat(32),new Actor(writer,"01".repeat(32),1),
                new Actor(observer,"02".repeat(32),2),false,ByteString.EMPTY,ByteString.EMPTY,Optional.of(slot),end);
    }
    @Test void canonicalBoundedLocator()throws Exception {
        var w=write("0d".repeat(32));var x=new ManagedNativeSlotLocator(w,OP,SDK,Instant.ofEpochSecond(30));
        var key="private/native-proof/native-membership/"+stableTable(w)+"/"+w.fingerprint()+".bin";
        var archive=new TransferTarget(StorageType.S3,w.proofNamespace().providerScopeSha256(),key,100,"a9".repeat(32));
        var archiveLocator=new ManagedNativeSlotLocator(w,OP,archive,x.deadline(),false,true);
        assertEquals(archiveLocator,ManagedNativeSlotLocator.parse(archiveLocator.bytes()));
        assertThrows(IllegalArgumentException.class,()->new ManagedNativeSlotLocator(w,OP,archive,x.deadline(),true,true));
        assertThrows(IllegalArgumentException.class,()->new ManagedNativeSlotLocator(w,OP,new TransferTarget(StorageType.S3,
             archive.scopeSha256(),key.replace("native-membership","other"),100,archive.contentSha256()),x.deadline(),false,true));
        assertEquals(x,ManagedNativeSlotLocator.parse(x.bytes()));
        assertThrows(IllegalArgumentException.class,()->ManagedNativeSlotLocator.parse(Arrays.copyOf(x.bytes(),x.bytes().length+1)));
        assertThrows(IOException.class,()->ManagedNativeSlotLocator.parse(Arrays.copyOf(x.bytes(),x.bytes().length-1)));
        assertThrows(IllegalArgumentException.class,()->ManagedNativeSlotLocator.parse(new byte[ManagedNativeSlotLocator.MAX_BYTES+1]));
        assertThrows(IllegalArgumentException.class,()->new ManagedNativeSlotLocator(w,OP,
            new TransferTarget(StorageType.S3,"09".repeat(32),SDK.objectKey(),SDK.sizeBytes(),SDK.contentSha256()),x.deadline()));
    }
    @Test void onlyOriginalPeerReceivesLocator(@TempDir Path dir)throws Exception{
        try(var ca=new TestTlsAuthority(dir)){
            var writer=ca.issue("original-native-writer","localhost",false);var observer=ca.issue("original-native-observer","localhost",false);
            String own=leaf(writer.certificateChain()),other=leaf(observer.certificateChain());var w=write(own);
            var server=HttpsServer.create(new InetSocketAddress("127.0.0.1",0),0);
            var tls=PemMutualTls.context(observer.certificateChain(),observer.privateKey(),ca.root());
            server.setHttpsConfigurator(new HttpsConfigurator(tls){
                @Override public void configure(HttpsParameters p){var params=tls.getDefaultSSLParameters();params.setNeedClientAuth(true);p.setSSLParameters(params);}
            });
            var calls=new AtomicInteger();var seen=new java.util.concurrent.atomic.AtomicReference<Throwable>();
            server.createContext(ManagedNativeSlotLocator.PATH,exchange->{
                try(exchange){
                    var ssl=((HttpsExchange)exchange).getSSLSession();
                    assertEquals(own,Sha256Digests.sha256Hex(ssl.getPeerCertificates()[0].getEncoded()));
                    assertEquals("Bearer native-peer",exchange.getRequestHeaders().getFirst("Authorization"));
                    var actual=ManagedNativeSlotLocator.parse(exchange.getRequestBody().readAllBytes());
                    assertEquals(w,actual.write());assertEquals(OP,actual.admission());assertEquals(SDK,actual.sdk());
                    calls.incrementAndGet();exchange.sendResponseHeaders(204,-1);
                }catch(Throwable t){seen.set(t);}
            });server.start();
            try{
                var endpoint=URI.create("https://localhost:"+server.getAddress().getPort()+ManagedNativeSlotLocator.PATH);
                var peer=new MetaNativeSlotPeer(endpoint,new ShuffleTlsConfig(writer.certificateChain(),writer.privateKey(),ca.root(),"localhost"),"native-peer");
                var end=Instant.now().plusSeconds(15);
                assertThrows(IOException.class,()->peer.verify(w,OP,SDK,ack(own,"ef".repeat(32),end),end,flow()));
                assertEquals(0,calls.get());
                peer.verify(w,OP,SDK,ack(own,other,end),end,flow());
                assertNull(seen.get());assertEquals(1,calls.get());
                var wrong=new MetaNativeSlotPeer(endpoint,new ShuffleTlsConfig(observer.certificateChain(),observer.privateKey(),ca.root(),"localhost"),"native-peer");
                assertThrows(SecurityException.class,()->wrong.verify(w,OP,SDK,ack(own,other,end),end,flow()));
                assertEquals(1,calls.get());
            }finally{server.stop(0);}
        }
    }
    private static String leaf(Path cert)throws Exception{
        try(var in=Files.newInputStream(cert)){return Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509").generateCertificate(in).getEncoded());}
    }
    private static MetaCallDeadline flow(){var d=Duration.ofSeconds(15);return MetaCallDeadline.start(MetaCallDeadline.absoluteAfter(d),d);}
}
