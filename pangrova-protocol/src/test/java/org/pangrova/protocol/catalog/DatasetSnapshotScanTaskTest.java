package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import java.util.Arrays;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class DatasetSnapshotScanTaskTest {
    private static ByteString hash(int value){byte[] b=new byte[32];Arrays.fill(b,(byte)value);return ByteString.copyFrom(b);}
    @Test void canonicalOriginalMatchesRaftAndCannotSignAnUnboundedTask(){
        var t=new DatasetSnapshotScanTask.Original("tenant","training","public","labels",3,hash(1),hash(2),hash(3),
                new UUID(0x0404040404040404L,0x0404040404040404L),47,2,hash(5),hash(6),hash(7),hash(8),hash(9),hash(10),hash(11));
        var raw=t.prefix().substring(6);
        assertEquals("8d447f24e983c4288369d368cee33974a1ae892bd814af07ca688308c3494366", Sha256Digests.sha256Hex(raw.toByteArray()));
        assertThrows(IllegalArgumentException.class,()->DatasetSnapshotScanTask.require(
                org.pangrova.protocol.v2.TaskRequest.getDefaultInstance(),t.prefix()));
        assertThrows(IllegalArgumentException.class,()->DatasetSnapshotScanTask.require(
                org.pangrova.protocol.v2.TaskRequest.getDefaultInstance(),t.prefix().substring(0,5)));
    }
}
