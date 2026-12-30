package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.IcebergSdkReopen;
import java.io.*;
import java.util.ArrayList;

/** Internal fixed-purpose mTLS message. The observer may select the locator before reading any Worker fragment. */
public final class ManagedNativeSdkMessage {
    public static final String MEDIA="application/vnd.pangrova.native-sdk-observation-v1";
    public static final long MAX_BYTES=5L*1024*1024+IcebergSdkReopen.MAX_FRAGMENTS_BYTES+ManagedNativeSlotLocator.MAX_BYTES;
    private static final int FORMAT=0x4e535301;
    private ManagedNativeSdkMessage(){}
    public static long size(byte[] locator,IcebergSdkReopen.Elected inputs){
        return 16L+locator.length+inputs.binding().size()+inputs.fragments().stream().mapToLong(x->4L+x.size()).sum();
    }
    public static void write(DataOutputStream out,byte[] locator,IcebergSdkReopen.Elected input,Runnable current)throws IOException{
        current.run();if(locator.length<1||locator.length>ManagedNativeSlotLocator.MAX_BYTES||size(locator,input)>MAX_BYTES)throw new IOException("Original SDK verifier envelope exceeds bound");
        out.writeInt(FORMAT);out.writeInt(locator.length);out.write(locator);out.writeInt(input.binding().size());input.binding().writeTo(out);
        out.writeInt(input.fragments().size());for(var f:input.fragments()){current.run();out.writeInt(f.size());f.writeTo(out);}
    }
    public static ManagedNativeSlotLocator locator(DataInputStream in)throws IOException{
        if(in.readInt()!=FORMAT)throw new IOException("Unknown original SDK verifier format");int n=in.readInt();
        if(n<1||n>ManagedNativeSlotLocator.MAX_BYTES)throw new IOException("Unbounded original SDK locator");
        var l=ManagedNativeSlotLocator.parse(bytes(in,n));if(!l.archive()||l.checkpoint())throw new IOException("Expected exact PIM1 scope");return l;
    }
    public static IcebergSdkReopen.Elected input(DataInputStream in,Runnable requireCurrent)throws IOException{
        requireCurrent.run();int n=in.readInt();if(n<1||n>IcebergSdkReopen.MAX_BINDING_BYTES)throw new IOException("Unbounded original output binding");
        var b=ByteString.copyFrom(bytes(in,n));int size=in.readInt();if(size<1||size>100000)throw new IOException("Unbounded original elected count");
        var rows=new ArrayList<ByteString>(size);long left=IcebergSdkReopen.MAX_FRAGMENTS_BYTES;
        for(int i=0;i<size;i++){requireCurrent.run();int len=in.readInt();if(len<1||len>left)throw new IOException("Unbounded original elected bytes");
            left-=len;rows.add(ByteString.copyFrom(bytes(in,len)));}
        if(in.read()!=-1)throw new IOException("Extra original SDK observation bytes");requireCurrent.run();return new IcebergSdkReopen.Elected(b,rows);
    }
    private static byte[] bytes(DataInputStream in,int n)throws IOException{var b=in.readNBytes(n);if(b.length!=n)throw new EOFException();return b;}
}
