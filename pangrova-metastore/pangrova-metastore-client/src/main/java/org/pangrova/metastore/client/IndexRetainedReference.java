package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
/** Two original metadata versions for an explicitly selected historical generation. Presence in current Iceberg must be checked separately. */
@Internal
public record IndexRetainedReference(IndexAuthorityClient.Generation index,UUID attempt,UUID table,String root,
        long snapshot,long authorization,long catalog,long attachedAt,long taggedHead,long currentHead,String witness,
        String taggedUri,ObjectRef tagged,String currentUri,ObjectRef current) {
    public IndexRetainedReference {
        if(attempt.equals(new UUID(0,0))||table.equals(new UUID(0,0))||snapshot<=0||authorization<=0||catalog<=0||attachedAt<=0
                ||taggedHead<2||currentHead<taggedHead||root.endsWith("/")||!taggedUri.startsWith(root+"/metadata/")||!currentUri.startsWith(root+"/metadata/")
                ||!tagged.revision().matchesLocation(taggedUri,tagged.revision().sizeBytes())||!current.revision().matchesLocation(currentUri,current.revision().sizeBytes())
                ||current.revision().provider()!=tagged.revision().provider()||!current.revision().scopeSha256().equals(tagged.revision().scopeSha256())
                ||currentHead==taggedHead && (!taggedUri.equals(currentUri)||!tagged.equals(current)))throw invalid();
        SourceCatalogIntentCodec.digestBytes(witness);tagged.requireLimit(IndexSnapshotReference.MAX_BYTES);current.requireLimit(IndexSnapshotReference.MAX_BYTES);
    }
    static IndexRetainedReference decode(ByteString payload,IndexAuthorityClient.Generation id,UUID table,long published,IndexAuthorityClient.Scope scope){
        if(payload.size()>32*1024)throw invalid();
        try(var in=new DataInputStream(payload.newInput())){
            if(in.readUnsignedByte()!=1)throw invalid();
            var observed=new IndexAuthorityClient.Generation(uuid(in),in.readInt());String raw=text(in,512);var attempt=UUID.fromString(raw);
            var v=new IndexRetainedReference(observed,attempt,uuid(in),text(in,4096),in.readLong(),in.readLong(),in.readLong(),in.readLong(),
                    in.readLong(),in.readLong(),HexFormat.of().formatHex(in.readNBytes(32)),text(in,8192),ImmutableRootRefCodec.readObject(in),
                    text(in,8192),ImmutableRootRefCodec.readObject(in));
            if(!id.equals(v.index())||!raw.equals(attempt.toString())||!table.equals(v.table())||scope.authorizationRevision()!=v.authorization()
                    ||scope.catalogRevision()!=v.catalog()||published<=v.attachedAt()||in.read()!=-1)throw invalid();
            return v;
        }catch(IOException e){throw new IllegalArgumentException("Invalid retained Iceberg reference scope",e);}
    }
    private static UUID uuid(DataInputStream in)throws IOException{return new UUID(in.readLong(),in.readLong());}
    private static String text(DataInputStream in,int max)throws IOException{
        int n=in.readUnsignedShort();if(n<=0||n>max)throw invalid();byte[] v=in.readNBytes(n);if(v.length!=n)throw new EOFException();
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(v)).toString();
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Invalid original tag audit");}
}
