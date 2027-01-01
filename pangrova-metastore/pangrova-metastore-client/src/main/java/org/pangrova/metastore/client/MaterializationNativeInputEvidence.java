package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.UUID;

import static org.pangrova.metastore.client.MaterializationInputCodec.frame;
import static org.pangrova.metastore.client.MaterializationInputCodec.text;

/** Applied actual Native input, not a read grant or independently trusted root digest. */
@Internal
public record MaterializationNativeInputEvidence(UUID uuid,String root,MetadataReceipt metadata,
        ByteString head,long snapshot,ByteString membershipSha256,
        IcebergNativeMembershipEvidence membership,Map<Integer,String> fields) {
    public static MaterializationNativeInputEvidence decode(ByteString raw)throws IOException{
        if(raw.isEmpty()||raw.size()>64*1024)throw denied();
        try(var in=new DataInputStream(raw.newInput())){
            if(!Arrays.equals(in.readNBytes(4),new byte[]{'M','N','I','1'}))throw denied();
            var uuid=new UUID(in.readLong(),in.readLong());
            var root=text(in,4096);var uri=text(in,4096);
            var exact=ImmutableRootRefCodec.decodeObject(frame(in,16*1024).toByteArray(),1024*1024);
            var head=ByteString.copyFrom(in.readNBytes(32));long snapshot=in.readLong();
            var digest=ByteString.copyFrom(in.readNBytes(32));
            var canonical=frame(in,32*1024);
            var membership=IcebergNativeMembershipEvidence.fromAuthorizedSnapshot(canonical,digest,
                    ByteString.copyFromUtf8("system/security-source-publication/v1"),root,exact.revision(),snapshot);
            int n=in.readUnsignedShort();if(n<1||n>1024||uuid.equals(new UUID(0,0)))throw denied();
            int prior=0;Map<Integer,String> fields=new LinkedHashMap<>();var names=new HashSet<String>();
            for(int i=0;i<n;i++){
                int id=in.readInt();String name=text(in,256);
                if(id<=prior||!names.add(name))throw denied();
                prior=id;fields.put(id,name);
            }
            if(in.read()!=-1 || head.size()!=32 || digest.size()!=32
                    || !exact.revision().matchesLocation(uri,exact.revision().sizeBytes()))throw denied();
            return new MaterializationNativeInputEvidence(uuid,root,new MetadataReceipt(uri,exact.revision(),exact.contentSha256()),
                    head,snapshot,digest,membership,Map.copyOf(fields));
        }
    }
    private static IOException denied(){return new IOException("Invalid original native materialization source");}
}
