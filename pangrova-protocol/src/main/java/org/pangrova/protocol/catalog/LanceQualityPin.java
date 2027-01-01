package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import java.nio.ByteBuffer;
import java.util.HexFormat;
import org.pangrova.common.crypto.Sha256Digests;

/** Detached metadata commitment, not a read grant. The original borrowed rule and source are rechecked on every use. */
public record LanceQualityPin(long revision,long version,long headRevision,String originalPin,String fingerprint,String manifest,boolean blob) {
    public LanceQualityPin {
        if(revision<=0 || version<=0 || version==Long.MAX_VALUE || blob && version>64 || headRevision!=version+1)throw invalid();
        for(var hash:java.util.List.of(originalPin,fingerprint,manifest))if(!Sha256Digests.isSha256Hex(hash)||hash.equals("0".repeat(64)))throw invalid();
    }
    public ByteString bytes(){
        var b=ByteBuffer.allocate(125).putInt(0x4c514e31).put((byte)(blob ? 5 : 4)).putLong(revision).putLong(version).putLong(headRevision);
        for(var h:java.util.List.of(originalPin,fingerprint,manifest))b.put(HexFormat.of().parseHex(h));
        return ByteString.copyFrom(b.array());
    }
    public static LanceQualityPin decode(ByteString raw) {
        if(raw.size()!=125)throw invalid();var b=raw.asReadOnlyByteBuffer();if(b.getInt()!=0x4c514e31)throw invalid();
        byte kind=b.get();
        if(kind!=4 && kind!=5)throw invalid();
        return new LanceQualityPin(b.getLong(),b.getLong(),b.getLong(),hash(b),hash(b),hash(b),kind==5);
    }
    private static String hash(ByteBuffer b){byte[] v=new byte[32];b.get(v);return HexFormat.of().formatHex(v);}
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Invalid immutable original Lance quality pin");}
}
