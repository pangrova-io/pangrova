package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import java.nio.ByteBuffer;
import java.util.HexFormat;
import org.pangrova.common.crypto.Sha256Digests;

/** Detached metadata commitment, not a read grant. Its original SQL owner and source are rechecked on every use. */
public record OrdinaryLanceScalarPin(long revision,long version,long headRevision,String ownerSource,String fingerprint,String manifest,
        boolean ossBtree) {
    public OrdinaryLanceScalarPin(long revision,long version,long headRevision,String ownerSource,String fingerprint,String manifest) {
        this(revision,version,headRevision,ownerSource,fingerprint,manifest,false);
    }
    public OrdinaryLanceScalarPin {
        if(revision<=0 || version<=0 || version==Long.MAX_VALUE || headRevision!=version+1)throw invalid();
        for(var hash:java.util.List.of(ownerSource,fingerprint,manifest))if(!Sha256Digests.isSha256Hex(hash)||hash.equals("0".repeat(64)))throw invalid();
    }
    public ByteString bytes(){
        var b=ByteBuffer.allocate(125).putInt(ossBtree ? 0x4c424e31 : 0x4c534e31).put((byte)(ossBtree ? 5 : 3)).putLong(revision).putLong(version).putLong(headRevision);
        for(var h:java.util.List.of(ownerSource,fingerprint,manifest))b.put(HexFormat.of().parseHex(h));
        return ByteString.copyFrom(b.array());
    }
    public static OrdinaryLanceScalarPin decode(ByteString raw) {
        if(raw.size()!=125)throw invalid();var b=raw.asReadOnlyByteBuffer();int marker=b.getInt();byte kind=b.get();
        if(!(marker==0x4c534e31 && kind==3 || marker==0x4c424e31 && kind==5))throw invalid();
        return new OrdinaryLanceScalarPin(b.getLong(),b.getLong(),b.getLong(),hash(b),hash(b),hash(b),kind==5);
    }
    private static String hash(ByteBuffer b){byte[] v=new byte[32];b.get(v);return HexFormat.of().formatHex(v);}
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Invalid immutable ordinary Lance SQL pin");}
}
