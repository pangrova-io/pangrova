package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.TaskRequest;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

/** Binds the actual planned, retained ordinary SDK source to one signed Native read. Never a Blob, write or export. */
public final class DatasetSnapshotScanTask {
    public static final ByteString MARKER=ByteString.copyFrom(new byte[]{(byte)0xff,'D','S','S'});
    private DatasetSnapshotScanTask(){}
    public record Original(String tenant,String catalog,String schema,String dataset,long release,ByteString hold,
            ByteString lease,ByteString manifest,UUID table,long snapshot,long revision,ByteString head,ByteString membership,
            ByteString metadata,ByteString originalPlan,ByteString physicalPlan,ByteString split,ByteString inventory){
        public Original {
            if(release<=0 || snapshot<=0 || revision<2 || table.equals(new UUID(0,0)))throw invalid();
            for(var id:List.of(tenant,catalog,schema,dataset)) if(id.isBlank()||id.equals("*")||!id.equals(id.strip())
                    ||id.length()>1024||id.chars().anyMatch(Character::isISOControl))throw invalid();
            for(var id:List.of(hold,lease,manifest,head,membership,metadata,originalPlan,physicalPlan,split,inventory))
                if(id.size()!=32||id.equals(ByteString.copyFrom(new byte[32])))throw invalid();
        }
        public ByteString prefix(){
            try(var bytes=new ByteArrayOutputStream();var o=new DataOutputStream(bytes)){
                o.writeInt(0x44535331);
                for(var id:List.of(tenant,catalog,schema,dataset)){var raw=id.getBytes(StandardCharsets.UTF_8);if(raw.length>1024)throw invalid();
                    o.writeShort(raw.length);o.write(raw);}
                o.writeLong(release);for(var id:List.of(hold,lease,manifest))id.writeTo(o);
                o.writeLong(table.getMostSignificantBits());o.writeLong(table.getLeastSignificantBits());o.writeLong(snapshot);o.writeLong(revision);
                for(var id:List.of(head,membership,metadata,originalPlan,physicalPlan,split,inventory))id.writeTo(o);
                if(bytes.size()>1536)throw invalid();
                return MARKER.concat(ByteString.copyFrom(ByteBuffer.allocate(2).putShort((short)bytes.size()).array()))
                        .concat(ByteString.copyFrom(bytes.toByteArray()));
            }catch(IOException e){throw new IllegalStateException(e);}
        }
        public void requireTask(TaskRequest task){
            if(!tenant.equals(task.getSecurity().getTenantId())||task.getSplitsCount()!=1||task.getExchangeInputsCount()!=0
                    ||task.getSubstraitPlan().isEmpty() || !physicalPlan.equals(hash(task.getSubstraitPlan()))
                    ||!split.equals(hash(task.getSplits(0).toByteString())))throw invalid();
            var selected=task.getSplits(0);
            var exact=org.pangrova.protocol.source.ExactSourceReadContract.require(selected);
            if(selected.getStartOffset()!=0||selected.getLength()!=exact.sizeBytes()||selected.getLength()<=0)throw invalid();
        }
    }
    public static Original require(TaskRequest task, ByteString wire){
        if(!wire.startsWith(MARKER)||wire.size()<6)throw invalid();
        try{
            var in=wire.asReadOnlyByteBuffer();in.position(4);int length=Short.toUnsignedInt(in.getShort());
            if(length<1||length>1536||in.remaining()<length)throw invalid();var r=in.slice();r.limit(length);
            if(r.getInt()!=0x44535331)throw invalid();
            var original=new Original(id(r),id(r),id(r),id(r),r.getLong(),h(r),h(r),h(r),new UUID(r.getLong(),r.getLong()),
                    r.getLong(),r.getLong(),h(r),h(r),h(r),h(r),h(r),h(r),h(r));
            if(r.hasRemaining()||!wire.startsWith(original.prefix()))throw invalid();
            original.requireTask(task);return original;
        }catch(java.nio.BufferUnderflowException bad){throw invalid();}
    }
    private static String id(ByteBuffer r){int n=Short.toUnsignedInt(r.getShort());if(n<1||n>1024||n>r.remaining())throw invalid();
        byte[] data=new byte[n];r.get(data);var str=ByteString.copyFrom(data);if(!str.isValidUtf8())throw invalid();return str.toStringUtf8();}
    private static ByteString h(ByteBuffer r){byte[] d=new byte[32];r.get(d);return ByteString.copyFrom(d);}
    public static ByteString hash(ByteString data){return ByteString.copyFrom(Sha256Digests.sha256().digest(data.toByteArray()));}
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Invalid original ordinary Dataset scan");}
}
