package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import java.nio.file.Path;
import java.nio.file.Files;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.*;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.tls.PemMutualTls;
import static org.junit.jupiter.api.Assertions.*;

/** The detached transport must recognize the dedicated signer domains; live Worker selection is a separate gate. */
final class PrivateLanceApprovalSigningTest {
    @Test void signsOriginalReaderPurposeAndRejectsAnUnassignedPrefix(@TempDir Path tmp) throws Exception {
        try(var ca=new TestTlsAuthority(tmp)){
            var identity=ca.issue("coord","coordinator.test",false);
            try(var in=Files.newInputStream(identity.certificateChain())){
                var leaf=(X509Certificate)CertificateFactory.getInstance("X.509").generateCertificate(in);
                var key=PemMutualTls.privateKey(identity.privateKey());
                var end=Instant.now().plusSeconds(60);
                var route=MetaWireCodec.encodeRoute(new MetaRoute(new byte[]{1},new byte[]{2},new byte[]{3},1,1,1));
                var seal=TaskAdmissionSealRequest.newBuilder().setDeadlineEpochMs(end.toEpochMilli())
                        .setCanonicalRequestChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                                .setDigest(ByteString.copyFromUtf8("s".repeat(32))))
                        .setAttempt(TaskAttemptId.newBuilder().setTaskId("stage-0").setQueryOrJobId("reader").setControlEpoch(1)
                                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder().setAdmissionDomainId("domain")
                                        .setIncarnationId("incarnation")).setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                                        .setOwnerId("coord").setOwnerIncarnation("boot").setFencingToken(8))).build();
                java.util.function.Function<ByteString,ByteString> sign=prefix->ReadTaskApproval.sign(prefix,route,seal,
                        new SourceIssuerIntentCodec.Owner("tenant","alice"),"44".repeat(32),"worker",7,end,leaf,key);
                for(var input:java.util.List.of(SubmitTaskRequest.PROTECTED_LANCE_READ_PREFIX,SubmitTaskRequest.ORDINARY_LANCE_SCALAR_PREFIX)){
                    var output=sign.apply(input);
                    assertTrue(output.startsWith(input)); assertTrue(output.size()>input.size()+leaf.getEncoded().length);
                }
                assertThrows(IllegalArgumentException.class,()->sign.apply(ByteString.copyFrom(new byte[]{(byte)255,'L','?','!'})));
            }
        }
    }
}
