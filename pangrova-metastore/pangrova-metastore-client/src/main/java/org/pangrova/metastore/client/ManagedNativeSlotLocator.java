package org.pangrova.metastore.client;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.*;
import static org.pangrova.metastore.client.ManagedFormatIntentCodec.*;
import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;

/** Private writer-to-observer original locator. No storage credential, ability to choose an
 * endpoint, PUT grant, or purported provider version. The observer reselects the real ACK. */
@Internal
public record ManagedNativeSlotLocator(Write write,ByteString admission,TransferTarget sdk,Instant deadline,boolean checkpoint,boolean archive) {
    public ManagedNativeSlotLocator(Write w,ByteString a,TransferTarget s,Instant d,boolean k){this(w,a,s,d,k,false);}
    public ManagedNativeSlotLocator(Write w,ByteString a,TransferTarget s,Instant d){this(w,a,s,d,false);}
    public static final String PATH="/v1/task/managed-native-slot/verify";
    public static final String MEDIA="application/vnd.pangrova.native-slot-v1";
    public static final int MAX_BYTES=32*1024;
    public ManagedNativeSlotLocator {
        Objects.requireNonNull(write);Objects.requireNonNull(sdk);Objects.requireNonNull(deadline);
        if(admission==null||admission.size()!=32||write.format()!=Format.ICEBERG
                ||checkpoint&&archive ||!(archive?write.proofNamespace().providerScopeSha256():write.identity().storageNamespaceSha256()).equals(sdk.scopeSha256())
                ||archive&&!ManagedFormatIntentCodec.membershipKey(write).equals(sdk.objectKey())
                ||deadline.getNano()%1000!=0)throw invalid();
    }
    public byte[] bytes(){
        var b=encode(out->{
            out.writeInt(archive?0x4e535203:checkpoint?0x4e535202:0x4e535201);instant(out,deadline);
            instant(out,write.owner().anchor().acquiredAt());instant(out,write.owner().anchor().expiresAt());
            ManagedFormatIntentCodec.write(out,write);admission.writeTo(out);frame(out,sdk.canonicalBytes(Long.MAX_VALUE));
        });
        if(b.length>MAX_BYTES)throw invalid();return b;
    }
    public static ManagedNativeSlotLocator parse(byte[] original)throws IOException{
        if(original==null||original.length>MAX_BYTES)throw invalid();
        try(var in=new DataInputStream(new ByteArrayInputStream(original))){
            int fmt=in.readInt();if(fmt!=0x4e535201 && fmt!=0x4e535202 && fmt!=0x4e535203)throw invalid();var end=time(in);var acquired=time(in);var expires=time(in);
            if(in.readUnsignedByte()!=Format.ICEBERG.tag())throw invalid();
            var identity=new Identity(string(in,1024),string(in,1024),string(in,1024),string(in,1024),string(in,4096),in.readLong(),
                    new UUID(in.readLong(),in.readLong()),string(in,4096),digest(in),ByteString.copyFrom(framed(in,128)));
            var namespace=new Namespace(string(in,4096),digest(in),digest(in),digest(in),ImmutableRootRefCodec.readObject(in));
            var owner=new DdlOwner(new ExecutionAnchor(string(in,4096),string(in,4096),string(in,4096),in.readLong(),acquired,expires),
                    digest(in),in.readLong());
            var write=new Write(Format.ICEBERG,identity,namespace,owner,string(in,4096),digest(in),digest(in),digest(in),digest(in),digest(in),
                    digest(in),digest(in),digest(in),in.readLong());
            var lookup=new ManagedNativeSlotLocator(write,ByteString.copyFrom(exact(in,32)),TransferTarget.decode(framed(in,1200),Long.MAX_VALUE),end,fmt==0x4e535202,fmt==0x4e535203);
            if(in.read()!=-1||!Arrays.equals(original,lookup.bytes()))throw invalid();return lookup;
        }
    }
    private static void instant(DataOutputStream out,Instant t)throws IOException{out.writeLong(t.getEpochSecond());out.writeInt(t.getNano());}
    private static Instant time(DataInputStream in)throws IOException{long s=in.readLong();int n=in.readInt();if(n<0||n>=1_000_000_000)throw invalid();return Instant.ofEpochSecond(s,n);}
    private static String digest(DataInputStream in)throws IOException{return HexFormat.of().formatHex(exact(in,32));}
    private static String string(DataInputStream i,int max)throws IOException{return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(framed(i,max))).toString();}
    private static byte[] framed(DataInputStream i,int max)throws IOException{int n=i.readUnsignedShort();if(n==0||n>max)throw invalid();return exact(i,n);}
    private static byte[] exact(DataInputStream in,int n)throws IOException{byte[] b=in.readNBytes(n);if(n!=b.length)throw new EOFException();return b;}
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Invalid bounded original native observer locator");}
}
