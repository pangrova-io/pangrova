package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.LanceQualityTaskContract;
import org.pangrova.protocol.v2.TaskRequest;

/** Original rule/task seal; the worker independently obtains the exact provider roster. */
public final class LanceQualityTask {
    private LanceQualityTask() {}
    public static ByteString approval(LanceQualityReaderClient.Pin pin,TaskRequest task) {
        var i=pin.request();
        if(!task.getAttempt().getQueryOrJobId().equals(i.childExecution())
                || !task.getSecurity().getTenantId().equals(i.source().tenant())
                || !task.getSecurity().getPrincipal().equals(i.principal()))throw new SecurityException("Lance quality task has a different owner");
        int stage=i.stage()==LanceQualityReaderClient.Stage.COUNTS?1:2;
        return LanceQualityTaskContract.prefix(task,stage,i.expressionSha256(),ByteString.copyFrom(i.body()),pin.revision(),pin.sha256());
    }
    public static LanceScalarTask.Evidence evidence(TaskRequest task,ByteString signed,ByteString input){
        var canonical=LanceQualityTaskContract.require(task,signed).substring(4);
        var split=task.getSplits(0);
        var pin=org.pangrova.protocol.catalog.LanceQualityPin.decode(split.getFileDetail().getScanPartition().getLanceQualityPin());
        var projected=org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.requirePlan(task.getSubstraitPlan(),split.getSourceId());
        if(input.size()>96*1024)throw denied();
        try(var in=new java.io.DataInputStream(input.newInput());var header=new java.io.DataInputStream(canonical.newInput())){
            if(in.readInt()!=0x4c515732 || !read(in,2176).equals(canonical))throw denied();
            header.readUnsignedByte();header.readNBytes(32);
            try(var owner=new java.io.DataInputStream(read(header,2048).newInput())){
                for(int i=0;i<3;i++)read(owner,1024);
                owner.readLong();owner.readNBytes(32);owner.readLong();owner.readNBytes(32);
                for(int i=0;i<2;i++)read(owner,1024);
                if(owner.readLong()!=pin.revision())throw denied();
                for(int i=0;i<7;i++)read(owner,8192);
                long generation=owner.readLong();owner.readLong();
                byte[] scope=new byte[32];owner.readFully(scope);
                String scopeSha=java.util.HexFormat.of().formatHex(scope);
                if(owner.readLong()!=pin.version() || generation<=0)throw denied();
                long rows=in.readLong();if(rows<0)throw denied();
                var manifest=ImmutableRootRefCodec.readObject(in);manifest.requireLimit(8L<<20);
                String prefix=java.net.URI.create(split.getOpaqueLocation()).getRawPath().substring(1)+"/";
                if(!manifest.revision().provider().equals(org.pangrova.common.enums.StorageType.S3)
                        || !manifest.revision().scopeSha256().equals(scopeSha) || !pin.manifest().equals(manifest.contentSha256())
                        || !manifest.revision().objectKey().equals(prefix+"_pangrova/prepared/"+pin.fingerprint()+".manifest"))throw denied();
                int count=in.readUnsignedShort();if(count>256 || count==0&&rows>0)throw denied();
                var files=new java.util.ArrayList<org.pangrova.metastore.api.ImmutableRootRef.ObjectRef>();
                var keys=new java.util.HashSet<String>();
                for(int i=0;i<count;i++){
                    var f=ImmutableRootRefCodec.readObject(in);f.requireLimit(64L<<20);String key=f.revision().objectKey();
                    if(f.revision().provider()!=manifest.revision().provider() || !f.revision().scopeSha256().equals(scopeSha)
                            || !key.startsWith(prefix+"data/") || !key.endsWith(".lance") || !keys.add(key))throw denied();
                    files.add(f);
                }
                long total=0;for(var part:task.getSplitsList()){var f=part.getFileDetail().getScanPartition();
                    total=Math.addExact(total,f.hasVisibleRows()?f.getVisibleRows():f.getPhysicalRows());}
                if(in.read()!=-1 || rows!=total)throw denied();
                return new LanceScalarTask.Evidence(generation,scopeSha,rows,manifest,files,projected);
            }
        }catch(java.io.IOException e){throw new IllegalArgumentException("Invalid original Lance quality evidence",e);}
    }
    private static ByteString read(java.io.DataInputStream in,int max)throws java.io.IOException{
        int n=in.readUnsignedShort();if(n<1||n>max)throw denied();byte[] b=new byte[n];in.readFully(b);return ByteString.copyFrom(b);
    }
    private static IllegalArgumentException denied(){return new IllegalArgumentException("Different original Lance quality evidence");}
}
