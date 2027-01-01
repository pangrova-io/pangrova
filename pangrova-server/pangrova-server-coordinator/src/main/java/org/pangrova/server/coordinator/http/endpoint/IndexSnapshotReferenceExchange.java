package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.metastore.client.IndexAuthorityClient.Generation;
import org.pangrova.metastore.client.IndexAuthorityClient.Scope;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.UUID;

/** The private peer may ask only about an already-known original START. No object name, bytes or signing input. */
public final class IndexSnapshotReferenceExchange {
    public static final String PATH="/v1/task/index-snapshot-reference/verify";
    public static final String MEDIA="application/octet-stream";
    public static final int REQUEST_LIMIT=4096;
    public static final int RESPONSE_SIZE=44;
    private static final int REQUEST=0x494e5101;
    private static final int RESPONSE=0x494e5201;
    private IndexSnapshotReferenceExchange() {}
    public record Known(Scope scope,Generation generation,UUID attempt,long started) {
        public Known {
            java.util.Objects.requireNonNull(scope);java.util.Objects.requireNonNull(generation);
            if(attempt.equals(new UUID(0,0))||started<=0)throw invalid();
        }
        public byte[] bytes() throws IOException {
            var buffer=new ByteArrayOutputStream();
            try(var out=new DataOutputStream(buffer)){
                out.writeInt(REQUEST);put(out,scope.tenant());put(out,scope.principal());out.writeLong(scope.authorizationRevision());
                put(out,scope.catalog());put(out,scope.incarnation());out.writeLong(scope.catalogRevision());put(out,scope.schema());put(out,scope.table());
                uuid(out,generation.index());out.writeInt(generation.generation());uuid(out,attempt);out.writeLong(started);
            }
            if(buffer.size()>REQUEST_LIMIT)throw invalid();
            return buffer.toByteArray();
        }
        public static Known parse(byte[] bytes) throws IOException {
            if(bytes.length>REQUEST_LIMIT)throw invalid();
            try(var in=new DataInputStream(new ByteArrayInputStream(bytes))){
                if(in.readInt()!=REQUEST)throw invalid();
                var s=new Scope(get(in),get(in),in.readLong(),get(in),get(in),in.readLong(),get(in),get(in));
                var known=new Known(s,new Generation(uuid(in),in.readInt()),uuid(in),in.readLong());
                if(in.read()!=-1||!Arrays.equals(known.bytes(),bytes))throw invalid();return known;
            }
        }
    }
    /** Digest of the actual independent observation and its committed Meta revision; never a table-write permission. */
    public record Confirmation(long verified,String digest){
        public Confirmation {
            if(verified<=0 || digest==null || !digest.matches("[0-9a-f]{64}") || digest.equals("0".repeat(64)))throw invalid();
        }
        public byte[] bytes(){return ByteBuffer.allocate(RESPONSE_SIZE).putInt(RESPONSE).putLong(verified).put(HexFormat.of().parseHex(digest)).array();}
        public static Confirmation parse(byte[] value){
            if(value.length!=RESPONSE_SIZE)throw invalid();var in=ByteBuffer.wrap(value);
            if(in.getInt()!=RESPONSE)throw invalid();long revision=in.getLong();byte[] out=new byte[32];in.get(out);
            return new Confirmation(revision,HexFormat.of().formatHex(out));
        }
    }
    private static void uuid(DataOutputStream out,UUID value)throws IOException{out.writeLong(value.getMostSignificantBits());out.writeLong(value.getLeastSignificantBits());}
    private static UUID uuid(DataInputStream in)throws IOException{return new UUID(in.readLong(),in.readLong());}
    private static void put(DataOutputStream out,String value)throws IOException{
        byte[] bytes=value.getBytes(StandardCharsets.UTF_8);if(bytes.length<1||bytes.length>1024)throw invalid();out.writeShort(bytes.length);out.write(bytes);
    }
    private static String get(DataInputStream in)throws IOException{
        int n=in.readUnsignedShort();if(n<1||n>1024)throw invalid();byte[] bytes=in.readNBytes(n);
        if(bytes.length!=n)throw new EOFException();return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Invalid known index reference exchange");}
}
