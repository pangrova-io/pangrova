package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import java.io.*;
import java.util.*;

/** Decode the same applied original source policy selected by Meta for MAE only. */
@Internal
public record MaterializationEmptyEvidence(UUID uuid,String root,MetadataReceipt metadata,
        ByteString head,ByteString proof,Map<Integer,String> fields) {
    public MaterializationEmptyEvidence {
        fields=Map.copyOf(fields);
        if (uuid.equals(new UUID(0,0)) || head.size()!=32 || proof.size()!=32 || fields.isEmpty()) throw new IllegalArgumentException("Invalid original empty Iceberg declaration");
    }
    public static MaterializationEmptyEvidence decode(ByteString raw) throws IOException {
        if (raw.isEmpty() || raw.size()>64*1024) throw denied();
        try(var in=new DataInputStream(raw.newInput())) {
            if (!Arrays.equals(in.readNBytes(4),new byte[]{'M','E','S','1'})) throw denied();
            var uuid=new UUID(in.readLong(),in.readLong());
            String root=text(in,4096),uri=text(in,4096);
            var exact=ImmutableRootRefCodec.decodeObject(frame(in,16*1024),1024*1024);
            var head=ByteString.copyFrom(in.readNBytes(32));
            var proof=ByteString.copyFrom(in.readNBytes(32));
            int n=in.readUnsignedShort();
            if (n<1 || n>1024) throw denied();
            Map<Integer,String> fields=new LinkedHashMap<>();
            var names=new HashSet<String>();
            int prior=0;
            for(int i=0;i<n;i++){
                int id=in.readInt();String name=text(in,256);
                if(id<=prior || !names.add(name)) throw denied();
                fields.put(id,name);prior=id;
            }
            if(in.read()!=-1) throw denied();
            return new MaterializationEmptyEvidence(uuid,root,new MetadataReceipt(uri,exact.revision(),exact.contentSha256()),
                    head,proof,fields);
        }
    }
    private static byte[] frame(DataInputStream in,int max)throws IOException{
        int n=in.readInt();if(n<=0 || n>max)throw denied();
        byte[] value=in.readNBytes(n);if(value.length!=n)throw denied();return value;
    }
    private static String text(DataInputStream in,int max)throws IOException{
        var raw=ByteString.copyFrom(frame(in,max));if(!raw.isValidUtf8()||raw.toStringUtf8().isBlank())throw denied();
        return raw.toStringUtf8();
    }
    private static IOException denied(){return new IOException("Invalid original empty Iceberg declaration");}
}
