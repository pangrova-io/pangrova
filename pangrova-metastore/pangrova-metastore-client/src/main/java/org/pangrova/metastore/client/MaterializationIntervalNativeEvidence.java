package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.Selected;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

/** Authenticated original consumed preparation, carrying all three actual immutable membership proofs. */
public record MaterializationIntervalNativeEvidence(Endpoint target,Endpoint before,Endpoint base) {
    public record Endpoint(int role,ByteString originalUse,UUID uuid,long headRevision,long snapshot,ByteString head,
            String catalog,String schema,String table,String root,MetadataReceipt metadata,ByteString membershipSha256,
            IcebergNativeMembershipEvidence membership){}
    public static MaterializationIntervalNativeEvidence decode(ByteString raw,Selected selected)throws IOException{
        if(raw.isEmpty()||raw.size()>64*1024)throw denied();
        try(var in=new DataInputStream(raw.newInput())){
            if(!Arrays.equals(in.readNBytes(4),new byte[]{'M','I','I','1'}))throw denied();
            var body=frame(in,16*1024);var hash=Sha256Digests.sha256();
            hash.update("PANGROVA-META-MATERIALIZATION-INTERVAL-PREPARATION-V17\0".getBytes(StandardCharsets.US_ASCII));hash.update(body.toByteArray());
            if(!ByteString.copyFrom(hash.digest()).equals(selected.preparation())||in.readLong()!=selected.heldRevision()
                    ||!digest(in).equals(selected.retainedRoster())||!digest(in).equals(selected.interval()))throw denied();
            var endpoints=new ArrayList<Endpoint>(3);
            for(int role=1;role<=3;role++){
                if(in.readUnsignedByte()!=role)throw denied();
                var use=digest(in);var uuid=new UUID(in.readLong(),in.readLong());long head=in.readLong(),snapshot=in.readLong();var headSha=digest(in);
                String catalog=text(in,256),schema=text(in,256),table=text(in,256),root=text(in,4096),uri=text(in,4096);
                var metadata=ImmutableRootRefCodec.decodeObject(frame(in,16*1024).toByteArray(),64L*1024*1024);
                var proof=digest(in);var canonical=frame(in,32*1024);
                var membership=IcebergNativeMembershipEvidence.fromAuthorizedSnapshot(canonical,proof,
                        ByteString.copyFromUtf8("system/security-source-publication/v1"),root,metadata.revision(),snapshot);
                if(uuid.equals(new UUID(0,0))||head<=0||snapshot<=0||!catalog.equals(selected.catalog())
                        ||!metadata.revision().matchesLocation(uri,metadata.revision().sizeBytes()))throw denied();
                endpoints.add(new Endpoint(role,use,uuid,head,snapshot,headSha,catalog,schema,table,root,
                        new MetadataReceipt(uri,metadata.revision(),metadata.contentSha256()),proof,membership));
            }
            var target=endpoints.get(0);var before=endpoints.get(1);var base=endpoints.get(2);
            var roster=Sha256Digests.sha256();
            roster.update("PANGROVA-META-MATERIALIZATION-INTERVAL-RETAINED-ROSTER-V17\0".getBytes(StandardCharsets.US_ASCII));
            for(var endpoint:endpoints)roster.update(endpoint.originalUse().toByteArray());
            if(!ByteString.copyFrom(roster.digest()).equals(selected.retainedRoster())
                    ||!matches(base,selected.base())||!matches(target,selected.target())||before.snapshot()!=selected.beforeSnapshot()
                    ||!before.uuid().equals(target.uuid())||before.headRevision()>=target.headRevision()||!before.schema().equals(target.schema())
                    ||!before.table().equals(target.table())||!before.root().equals(target.root())||base.root().equals(target.root()))throw denied();
            // Keyed/CDC carries the exact signed grouped membership once, after
            // all three original role proofs; append/partition never carries it.
            if(selected.grouped()!=null){
                if(!Arrays.equals(in.readNBytes(4),new byte[]{'M','I','G','1'}))throw denied();
                var actual=org.pangrova.protocol.catalog.MaterializationGroupedMembership.read(in);
                if(!actual.equals(selected.grouped()))throw denied();
            }
            if(in.read()!=-1)throw denied();
            // The worker independently opens the exact original archive for
            // each evidence role; a different namespace grants nothing itself.
            return new MaterializationIntervalNativeEvidence(target,before,base);
        }
    }
    private static boolean matches(Endpoint actual,org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.Endpoint expected){
        return actual.uuid().equals(expected.uuid())&&actual.headRevision()==expected.headRevision()&&actual.snapshot()==expected.snapshot()
                &&actual.head().equals(expected.headSha256())&&actual.membershipSha256().equals(expected.membershipSha256())
                &&actual.schema().equals(expected.schema())&&actual.table().equals(expected.table());
    }
    private static ByteString frame(DataInputStream in,int limit)throws IOException{
        int bytes=in.readInt();if(bytes<=0||bytes>limit)throw denied();var body=in.readNBytes(bytes);
        if(body.length!=bytes)throw denied();return ByteString.copyFrom(body);
    }
    private static ByteString digest(DataInputStream in)throws IOException{
        var b=in.readNBytes(32);if(b.length!=32||Arrays.equals(b,new byte[32]))throw denied();return ByteString.copyFrom(b);
    }
    private static String text(DataInputStream in,int limit)throws IOException{
        var b=frame(in,limit);if(!b.isValidUtf8()||b.toStringUtf8().isBlank()||b.toStringUtf8().contains("\0"))throw denied();
        return b.toStringUtf8();
    }
    private static IOException denied(){return new IOException("Invalid independently authorized materialization interval");}
}
