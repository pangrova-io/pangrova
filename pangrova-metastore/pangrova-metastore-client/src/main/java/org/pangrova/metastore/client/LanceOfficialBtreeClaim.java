// SPDX-License-Identifier: Apache-2.0
package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceIntentKind;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.Objects;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.*;

/** A committed CREATE qualification is neither a Native invocation nor an index publication. */
public final class LanceOfficialBtreeClaim {
    private LanceOfficialBtreeClaim() {}
    /** The original signed release body is preserved byte for byte. Meta independently
     * verifies its original signer, worker cohort and selected immutable manifest. */
    public record Named(String worker, ByteString signer, ByteString body, ByteString signature) {
        public Named {
            if(worker==null||worker.isEmpty()||worker.getBytes(java.nio.charset.StandardCharsets.UTF_8).length>128
                    ||worker.chars().anyMatch(Character::isISOControl)|| signer.size()!=32||signature.size()!=64
                    ||body.isEmpty()||body.size()>4096||signer.equals(ByteString.copyFrom(new byte[32]))
                    ||signature.equals(ByteString.copyFrom(new byte[64]))) throw new IllegalArgumentException("Invalid original named B-tree role");
        }
        private void append(DataOutputStream out)throws IOException{
            text(out,worker,128);out.write(signer.toByteArray());frame(out,body.toByteArray());out.write(signature.toByteArray());
        }
    }
    public record Request(LanceOfficialBtreeSource source,Named builder,Named observer) {
        public Request {
            Objects.requireNonNull(source);
            if(builder.worker().equals(observer.worker()) || !builder.signer().equals(observer.signer()))
                throw new IllegalArgumentException("Independent B-tree observers must share the measured release but not the same worker");
        }
        byte[] body(){return encode(out->{out.writeByte(1);frame(out,source.canonical().toByteArray());builder.append(out);observer.append(out);});}
        ByteString operation(){return ByteString.copyFrom(hash(ascii("PANGROVA-META-LANCE-OSS-BTREE-QUALIFY-ORIGINAL-V1\0"),
                    encode(out->{writeOwner(out,source.owner());out.write(digestBytes(source.acceptance()));})));}
    }
    public record Receipt(Request original,long revision,ByteString digest){
        public Receipt{
            Objects.requireNonNull(original);
            if(revision<=0||digest.size()!=32||digest.equals(ByteString.copyFrom(new byte[32])))
                throw new IllegalStateException("Incomplete original B-tree claim receipt");
        }
    }
    static Receipt acquire(Channel ch,ReadRoute route,Request original,Instant deadline,MetaCallDeadline workflow){
        var op=original.operation();var wire=SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_LANCE_OFFICIAL_BTREE_VALUE,op,original.body(),deadline);
        var request=SourceAuthorityChecks.original(route,op,wire.intentSha256(),deadline).setLanceOfficialBtree(wire.envelope()).build();
        var result=new SourceMutationCall<Receipt>(ch,request,r->{
            SourceAuthorityChecks.requireReceipt(request,r);
            if(!r.hasLanceOfficialBtreeSha256())throw new IllegalStateException("Missing original OSS B-tree claim");
            return new Receipt(original,r.getAppliedRevision(),r.getLanceOfficialBtreeSha256());
        },reason->{throw new SecurityException("Original OSS B-tree claim rejected: "+reason);},null).mutate(deadline,workflow);
        if(result==null)throw new IllegalStateException("Unconfirmed original OSS B-tree claim; do not dispatch");return result;
    }
}
