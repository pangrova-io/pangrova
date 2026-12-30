package org.pangrova.metastore.client;

import static org.junit.jupiter.api.Assertions.*;
import com.google.protobuf.ByteString;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

final class IndexCommitWorkTest {
    private static final UUID TABLE=new UUID(7,1), INDEX=new UUID(5,2);
    private static void id(DataOutputStream out, UUID value)throws Exception{
        out.writeLong(value.getMostSignificantBits());out.writeLong(value.getLeastSignificantBits());
    }
    private static ByteString frame(Write writer)throws Exception{
        var buf=new ByteArrayOutputStream();try(var out=new DataOutputStream(buf)){writer.write(out);}
        return ByteString.copyFrom(buf.toByteArray());
    }
    interface Write {void write(DataOutputStream out)throws Exception;}
    @Test void discoveryIsBoundedUnsignedAndContainsNoNames()throws Exception{
        var raw=frame(out->{out.writeByte(1);id(out,TABLE);id(out,TABLE);out.writeLong(91);
            var digest=new byte[32];digest[0]=9;out.write(digest);out.writeByte(1);id(out,INDEX);out.writeInt(2);});
        var page=IndexCommitWork.page(raw,Optional.empty(),1);
        assertEquals(Optional.of(TABLE),page.next());assertEquals(1,page.tables().size());
        var table=page.tables().get(0);assertEquals(TABLE,table.id());assertEquals(91,table.revision());
        assertEquals(new IndexCommitWork.Index(INDEX,2),table.indices().get(0));
        assertThrows(IllegalStateException.class,()->IndexCommitWork.page(raw,Optional.of(TABLE),1));
        assertThrows(IllegalStateException.class,()->IndexCommitWork.page(raw.substring(0,raw.size()-1),Optional.empty(),1));
        var filtered=frame(out->{out.writeByte(1);id(out,TABLE);});
        assertEquals(Optional.of(TABLE),IndexCommitWork.page(filtered,Optional.empty(),1).next());
    }
    @Test void holderMustMatchExactlyTheDiscoveredUuidAndSuccessor()throws Exception{
        var row=new IndexCommitWork.Index(INDEX,2);var work=new IndexCommitWork.Table(TABLE,91,"11".repeat(32),java.util.List.of(row));
        var good=frame(out->{out.writeByte(1);id(out,TABLE);id(out,INDEX);out.writeInt(3);
            for(var s:java.util.List.of("tenant","lake","inc","schema","table","alice"))out.writeUTF(s);});
        var holder=IndexCommitWork.holder(good,work,row);assertEquals("alice",holder.principal());assertEquals(3,holder.generation());
        assertThrows(IllegalStateException.class,()->IndexCommitWork.holder(good,work,new IndexCommitWork.Index(new UUID(0,1),2)));
        assertThrows(IllegalStateException.class,()->IndexCommitWork.holder(good,work,new IndexCommitWork.Index(INDEX,0)));
        assertThrows(IllegalStateException.class,()->IndexCommitWork.holder(good.concat(ByteString.copyFrom(new byte[]{0})),work,row));
    }
    public static void main(String[] args)throws Exception{var tests=new IndexCommitWorkTest();tests.discoveryIsBoundedUnsignedAndContainsNoNames();tests.holderMustMatchExactlyTheDiscoveredUuidAndSuccessor();}
}
