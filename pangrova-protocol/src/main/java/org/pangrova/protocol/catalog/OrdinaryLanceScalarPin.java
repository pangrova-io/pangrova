package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import java.nio.ByteBuffer;
import java.util.HexFormat;
import org.pangrova.common.crypto.Sha256Digests;

/** Detached metadata commitment, not a read grant. Its original SQL owner and source are rechecked on every use. */
public record OrdinaryLanceScalarPin(long revision,long version,long headRevision,String ownerSource,String fingerprint,String manifest) {
    public OrdinaryLanceScalarPin {
        if(revision<=0 || version<=0 || version==Long.MAX_VALUE || headRevision!=version+1)throw invalid();
        for(var hash:java.util.List.of(ownerSource,fingerprint,manifest))if(!Sha256Digests.isSha256Hex(hash)||hash.equals("0".repeat(64)))throw invalid();
    }
    public ByteString bytes(){
        var b=ByteBuffer.allocate(125).putInt(0x4c534e31).put((byte)3).putLong(revision).putLong(version).putLong(headRevision);
        for(var h:java.util.List.of(ownerSource,fingerprint,manifest))b.put(HexFormat.of().parseHex(h));
        return ByteString.copyFrom(b.array());
    }
    public static OrdinaryLanceScalarPin decode(ByteString raw) {
        if(raw.size()!=125)throw invalid();var b=raw.asReadOnlyByteBuffer();if(b.getInt()!=0x4c534e31||b.get()!=3)throw invalid();
        return new OrdinaryLanceScalarPin(b.getLong(),b.getLong(),b.getLong(),hash(b),hash(b),hash(b));
    }
    private static String hash(ByteBuffer b){byte[] v=new byte[32];b.get(v);return HexFormat.of().formatHex(v);}
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Invalid immutable ordinary Lance SQL pin");}
}
