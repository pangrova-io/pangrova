package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

/** Shared Rust/Java original endpoint identity; a different column or byte window is a different admission. */
class DatasetBlobFlightTaskTest {
    @Test void originalRequestCommitsToOneDatasetVersionSourceFieldAndRange(){
        var hash=ByteString.copyFrom(new byte[32]);byte[] bytes=new byte[32];java.util.Arrays.fill(bytes,(byte)6);
        var manifest=ByteString.copyFrom(bytes);
        var original=DatasetBlobFlightTask.request("tenant","training","public","frames",3,manifest,"payload",7,13,32);
        assertThat(java.util.HexFormat.of().formatHex(original.toByteArray())).isEqualTo("49c2313d57b83556a185ef256c88549194a40626bc3425ada913bf39ddca4b33");
        for(var v:java.util.List.of(DatasetBlobFlightTask.request("tenant","training","public","frames",3,manifest,"payload",7,14,32),
                DatasetBlobFlightTask.request("tenant","training","public","frames",4,manifest,"payload",7,13,32),
                DatasetBlobFlightTask.request("tenant","training","public","frames",3,manifest,"other",7,13,32),
                DatasetBlobFlightTask.request("tenant","training","public","frames",3,manifest,"payload",8,13,32),
                DatasetBlobFlightTask.request("tenant","training","public","frames",3,manifest,"payload",7,13,0)))
            assertThat(v).isNotEqualTo(original);
        assertThatThrownBy(()->DatasetBlobFlightTask.request("tenant","training","public","frames",3,hash,"payload",7,13,32))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->DatasetBlobFlightTask.request("tenant","training","public","frames",3,manifest,"*",7,13,32))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
