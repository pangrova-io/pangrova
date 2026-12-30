package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import java.nio.ByteBuffer;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.*;

/** Bounded metadata only, from the independently enrolled tenant + exact output namespace. */
public final class NativeRetirementDiscovery {
    private NativeRetirementDiscovery(){}
    public record Cursor(UUID index,int generation){
        public Cursor{if(index==null||index.equals(new UUID(0,0))||generation<0)throw invalid();}
    }
    public record Drop(UUID table,Cursor index,long revision,String original,String manifest,long acl,String principal){
        public NativeIndexRetirement.Selection select(String tenant,UUID attempt,long epoch){
            return new NativeIndexRetirement.Selection(tenant,principal,acl,index.index(),index.generation(),table,revision,original,manifest,epoch,attempt,0);
        }
    }
    public record Page(Optional<Cursor> next,Optional<Drop> drop){}
    static ByteString search(NativeIndexRetirementDelegate actor,Optional<Cursor> after){
        return ByteString.copyFrom(encode(out->{out.writeByte(2);actor.append(out);out.writeBoolean(after.isPresent());
            if(after.isPresent()){var p=after.orElseThrow();out.writeLong(p.index().getMostSignificantBits());out.writeLong(p.index().getLeastSignificantBits());out.writeInt(p.generation());}}));
    }
    static Page page(Optional<Cursor> after,ByteString raw){
        try {
            var b=raw.asReadOnlyByteBuffer();if(b.get()!=3)throw invalid();
            var next=flag(b)?Optional.of(cursor(b)):Optional.<Cursor>empty();
            var found=Optional.<Drop>empty();
            if(flag(b)){var table=uuid(b);var id=cursor(b);long cut=b.getLong();String original=hex(b),manifest=hex(b);long acl=b.getLong();
                int len=Short.toUnsignedInt(b.getShort());if(len<1||len>1024||len>b.remaining()||cut<=0||acl<=0)throw invalid();
                byte[] text=new byte[len];b.get(text);String owner=java.nio.charset.StandardCharsets.UTF_8.newDecoder().onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
                        .decode(ByteBuffer.wrap(text)).toString();if(owner.isBlank()||owner.equals("*")||owner.indexOf(0)>=0)throw invalid();
                if(next.filter(c->!c.equals(id)).isPresent()||after.filter(c->compare(c,id)>=0).isPresent())throw invalid();
                found=Optional.of(new Drop(table,id,cut,original,manifest,acl,owner));}
            if(b.hasRemaining()||next.filter(n->after.filter(a->compare(a,n)>=0).isPresent()).isPresent())throw invalid();
            return new Page(next,found);
        }catch(java.nio.BufferUnderflowException|java.nio.charset.CharacterCodingException failure){throw invalid();}
    }
    private static boolean flag(ByteBuffer b){return switch(b.get()){case 0->false;case 1->true;default->throw invalid();};}
    private static int compare(Cursor a,Cursor b){int c=Long.compareUnsigned(a.index().getMostSignificantBits(),b.index().getMostSignificantBits());
        if(c==0)c=Long.compareUnsigned(a.index().getLeastSignificantBits(),b.index().getLeastSignificantBits());return c==0?Integer.compare(a.generation(),b.generation()):c;}
    private static Cursor cursor(ByteBuffer b){return new Cursor(uuid(b),b.getInt());}
    private static UUID uuid(ByteBuffer b){var u=new UUID(b.getLong(),b.getLong());if(u.equals(new UUID(0,0)))throw invalid();return u;}
    private static String hex(ByteBuffer b){var h=new byte[32];b.get(h);String v=java.util.HexFormat.of().formatHex(h);digestBytes(v);return v;}
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Invalid scoped Native DROP discovery page");}
}
