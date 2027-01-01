package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.*;

/** A typed, tenant/table-wide restriction. No SQL fragment, provider path lookup or ability to sign. */
@Internal
public final class LanceProtectedRead {
    private LanceProtectedRead() {}
    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid protected Lance policy");
    }
    public record BigintOperand(int fieldId, String name, long constant) {
        public BigintOperand {
            if (fieldId<0 || !name.matches("[A-Za-z_][A-Za-z_0-9]{0,127}")) throw invalid();
        }
        void write(DataOutputStream out) throws IOException {
            out.writeInt(fieldId);text(out,name,128);out.writeLong(constant);
        }
        static BigintOperand read(DataInputStream in) throws IOException {
            return new BigintOperand(in.readInt(),str(in,128),in.readLong());
        }
    }
    public record Field(int id,String name) {
        public Field {if(id<0 || name.isBlank() || name.length()>128 || name.indexOf('\0')>=0)throw invalid();}
    }
    public record Specification(ReadRoute route,SourcePublicationIntentCodec.SourceIdentity source,
            String schemaSha256,String declarationSha256,String administratorCertificateSha256,String operatorPublicKey,
            long originalVersion,boolean originalIsBlob,String originalFingerprint,String originalManifest,
            long expectedAuthorizationRevision,long administratorEnrollmentRevision,java.util.List<Field> fields,BigintOperand equals,Optional<BigintOperand> mask) {
        public Specification {
            fields=java.util.List.copyOf(fields);
            if(fields.isEmpty() || fields.size()>256 || fields.stream().map(f->f.name().toLowerCase(java.util.Locale.ROOT)).distinct().count()!=fields.size())throw invalid();
            for(int i=1;i<fields.size();i++)if(fields.get(i-1).id()>=fields.get(i).id())throw invalid();
            if(!fields.contains(new Field(equals.fieldId(),equals.name())) || mask.isPresent() && !fields.contains(new Field(mask.get().fieldId(),mask.get().name())))throw invalid();
            if (!route.hasOwnerEpoch() || !route.hasAuthorityEpoch() || !route.hasDirectoryRevision()
                    || route.getOwnerEpoch()<=0 || route.getDirectoryRevision()<=0 || route.getAuthorityEpoch()<=0
                    || originalVersion<=0 || expectedAuthorizationRevision<=0 || expectedAuthorizationRevision==Long.MAX_VALUE || administratorEnrollmentRevision<=0
                    || mask.stream().anyMatch(v->v.fieldId()==equals.fieldId() || v.name().equalsIgnoreCase(equals.name()))) throw invalid();
        }
        byte[] body() {return encode(out->{
            for (var b:java.util.List.of(route.getClusterIncarnation(),route.getGroupId(),route.getScopeId())) frame(out,b.toByteArray());
            out.writeLong(route.getOwnerEpoch());out.writeLong(route.getDirectoryRevision());out.writeLong(route.getAuthorityEpoch());
            SourcePublicationIntentCodec.writeSourceIdentity(out,source);
            for (var h:java.util.List.of(schemaSha256,declarationSha256,administratorCertificateSha256,operatorPublicKey)) out.write(digestBytes(h));
            out.writeLong(originalVersion);out.writeByte(originalIsBlob?1:0);out.write(digestBytes(originalFingerprint));out.write(digestBytes(originalManifest));
            out.writeLong(expectedAuthorizationRevision);out.writeLong(administratorEnrollmentRevision);
            out.writeShort(fields.size());for(var f:fields){out.writeInt(f.id());text(out,f.name(),128);}equals.write(out);
            out.writeByte(mask.isPresent()?1:0);if(mask.isPresent()) mask.orElseThrow().write(out);
        });}
        /** Bytes for the actual external/fixture operator to sign; this client cannot create its own grant. */
        public byte[] signingBody() {
            return encode(out->{out.write(ascii("PANGROVA-META-LANCE-PROTECTED-SQL-POLICY-V17\0"));out.write(body());});
        }
    }
    public record Signed(Specification policy,ByteString signature) {
        public Signed {if(signature.size()!=64 || signature.equals(ByteString.copyFrom(new byte[64])))throw invalid();}
        public byte[] canonical() { var v=encode(out->{out.write(policy.body());out.write(signature.toByteArray());});if(v.length>24*1024)throw invalid();return v; }
        public static Signed decode(ByteString raw) {
            if(raw.isEmpty() || raw.size()>24*1024)throw invalid();
            try(var in=new DataInputStream(raw.newInput())){
                var route=ReadRoute.newBuilder().setClusterIncarnation(bytes(in,1024)).setGroupId(bytes(in,1024)).setScopeId(bytes(in,1024))
                    .setOwnerEpoch(in.readLong()).setDirectoryRevision(in.readLong()).setAuthorityEpoch(in.readLong()).build();
                var src=new SourcePublicationIntentCodec.SourceIdentity(str(in,1024),str(in,1024),str(in,1024),str(in,1024),
                        str(in,1024),str(in,4096),str(in,1024),in.readLong(),in.readLong(),sha(in));
                var schema=sha(in);var document=sha(in);var admin=sha(in);var key=sha(in);
                var original=in.readLong();int blob=in.readUnsignedByte();if(blob>1)throw invalid();
                var fp=sha(in);var mh=sha(in);var current=in.readLong();var enrollment=in.readLong();int count=in.readUnsignedShort();if(count==0||count>256)throw invalid();
                var fields=new java.util.ArrayList<Field>(count);for(int i=0;i<count;i++)fields.add(new Field(in.readInt(),str(in,128)));
                var operand=BigintOperand.read(in);
                int tag=in.readUnsignedByte();if(tag>1)throw invalid();
                var mask=tag==0?Optional.<BigintOperand>empty():Optional.of(BigintOperand.read(in));
                var sig=new byte[64];in.readFully(sig);var result=new Signed(new Specification(route,src,schema,document,admin,key,original,blob==1,fp,mh,
                        current,enrollment,fields,operand,mask),ByteString.copyFrom(sig));
                if(in.read()!=-1 || !Arrays.equals(raw.toByteArray(),result.canonical())) throw invalid();
                return result;
            }catch(IOException e){throw new IllegalArgumentException("Truncated protected Lance policy",e);}
        }
    }
    /** SQL issuer's exact native metadata. It never contains DATA or permits reading a Blob. */
    public record Selection(Signed policy, String fingerprint, String manifestSha256, UUID uuid,
            long version, long headRevision, ByteString declaration,
            org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt manifest) {}
    static Selection selection(ByteString wire,UUID uuid,long version,long revision,ByteString declaration,
            java.util.function.Function<String,org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt> metadata){
        if(wire.size()>25*1024 || version<=0 || revision<=0 || declaration.isEmpty())throw invalid();
        try(var in=new DataInputStream(wire.newInput())){
            if(in.readInt()!=0x504c5031)throw invalid();
            var policy=Signed.decode(bytes(in,24*1024));var fingerprint=sha(in);var digest=sha(in);var manifest=metadata.apply(fingerprint);
            if (!manifest.sha256().equals(digest))throw invalid();
            var selected=new Selection(policy,fingerprint,digest,uuid,version,revision,declaration,manifest);
            if(in.read()!=-1 || !policy.policy().declarationSha256().equals(HexFormat.of().formatHex(Sha256Digests.sha256().digest(declaration.toByteArray()))))throw invalid();
            return selected;
        }catch(IOException e){throw new IllegalArgumentException("Truncated protected Lance selection",e);}
    }
    private static ByteString bytes(DataInputStream in,int max)throws IOException{
        int n=in.readUnsignedShort();if(n==0 || n>max)throw invalid();var b=new byte[n];in.readFully(b);return ByteString.copyFrom(b);
    }
    private static String str(DataInputStream in,int max)throws IOException{
        var b=bytes(in,max);if(!b.isValidUtf8())throw invalid();return b.toString(StandardCharsets.UTF_8);
    }
    private static String sha(DataInputStream in)throws IOException{
        var b=new byte[32];in.readFully(b);SourceAuthorityChecks.requireNonzeroDigest(b,"Lance protected");return HexFormat.of().formatHex(b);
    }
}
