package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** An exact live SQL reader of one original physical Native index, not the publisher's grant. */
@Internal
public final class NativeIndexReader {
    private NativeIndexReader() {}
    public record Request(DdlOwner owner, String acceptance, IndexAuthorityClient.Scope scope, UUID tableId,
            IndexAuthorityClient.Generation index, IcebergInputReader.Snapshot snapshot, String sourceRoster,
            String column,String originalSql,boolean textReader) {
        public Request(DdlOwner owner,String acceptance,IndexAuthorityClient.Scope scope,UUID table,
                IndexAuthorityClient.Generation index,IcebergInputReader.Snapshot snapshot,String roster,
                String column,String originalSql){this(owner,acceptance,scope,table,index,snapshot,roster,column,originalSql,false);}
        public Request {
            Objects.requireNonNull(owner);Objects.requireNonNull(scope);Objects.requireNonNull(index);
            Objects.requireNonNull(snapshot);Objects.requireNonNull(column);Objects.requireNonNull(originalSql);
            digestBytes(acceptance);digestBytes(sourceRoster);digestBytes(snapshot.headSha256());
            if (tableId.equals(new UUID(0,0)) || index.index().equals(new UUID(0,0)) || index.generation()<0
                    || snapshot.snapshotId()<=0 || snapshot.headRevision()<=0 || column.isBlank()
                    || originalSql.length()>16384 || originalSql.isBlank() || !StandardCharsets.US_ASCII.newEncoder().canEncode(originalSql)) throw invalid();
        }
        byte[] body() {
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out,owner);
                text(out,scope.tenant(),1024);text(out,scope.principal(),1024);out.write(digestBytes(acceptance));
                out.writeLong(scope.authorizationRevision());
                for(String name:new String[]{scope.tenant(),scope.catalog(),scope.incarnation(),scope.schema(),scope.table()})text(out,name,256);
                out.writeLong(tableId.getMostSignificantBits());out.writeLong(tableId.getLeastSignificantBits());
                out.writeLong(scope.catalogRevision());out.writeLong(snapshot.headRevision());out.writeLong(snapshot.snapshotId());
                out.write(digestBytes(snapshot.headSha256()));out.writeLong(index.index().getMostSignificantBits());
                out.writeLong(index.index().getLeastSignificantBits());out.writeInt(index.generation());out.write(digestBytes(sourceRoster));text(out,column,1024);
                byte[] sql=originalSql.getBytes(StandardCharsets.US_ASCII);out.writeShort(sql.length);out.write(sql);
            });
        }
        ByteString selection(int rank){
            if(rank < -1||rank>=4096)throw invalid();
            return ByteString.copyFrom(encode(out->{out.write(body());out.writeByte(rank<0?0:1);if(rank>=0)out.writeShort(rank);}));
        }
    }
    public record Held(Request request, GenerationClient.Submission original, long issued,
            GenerationClient.Publication publication, ByteString originalHolding) {}
    static Held decode(Request r,GenerationClient.Submission s,ByteString bytes,long at)throws IOException{
        try(var in=new DataInputStream(bytes.newInput())){
            var expected=r.body();
            if(!Arrays.equals(expected,in.readNBytes(expected.length)))throw invalid();
            long issued=in.readLong(),published=in.readLong();
            String manifest=hash(in),reports=hash(in);long seconds=in.readLong();int nanos=in.readInt();
            if(issued<=0||published<=issued||published>=at||nanos<0||nanos>=1_000_000_000||in.read()!=-1
                    ||!s.tenant().equals(r.scope().tenant()) || !s.artifact().equals(r.index().index().toString())
                    ||!s.generation().equals(Integer.toString(r.index().generation())) || !s.artifactType().equals(r.textReader()?"TEXT_INDEX":"VECTOR_INDEX"))throw invalid();
            return new Held(r,s,issued,new GenerationClient.Publication(manifest,reports,Instant.ofEpochSecond(seconds,nanos),published),bytes);
        }
    }
    private static String hash(DataInputStream in)throws IOException{
        var raw=in.readNBytes(32);if(raw.length!=32||Arrays.equals(raw,new byte[32]))throw invalid();
        return HexFormat.of().formatHex(raw);
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Invalid original Native index read");}
}
