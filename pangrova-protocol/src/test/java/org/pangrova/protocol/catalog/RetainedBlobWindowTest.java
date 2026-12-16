package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobPage;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedBlobWindowTest {
    @Test
    void distinguishesNullAndEmptyFromAnInvalidRange() {
        var extent = new BlobWindow("media", 4, 0, 0);
        extent.requireJoined(Optional.empty());
        extent.requireJoined(Optional.of(new BlobPage(0, ByteString.EMPTY)));
        var shifted = new BlobWindow("media", 4, 1, 0);
        assertThatThrownBy(() -> shifted.requireJoined(Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> shifted.requireJoined(Optional.of(new BlobPage(0, ByteString.EMPTY))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void reportsRangeFailureWithoutAcceptingAnUnjoinedShortPayload() {
        var requested = new BlobWindow("media", 4, 1, 2);
        requested.requireJoined(Optional.of(new BlobPage(3, ByteString.copyFromUtf8("ab"))));
        assertThatThrownBy(() -> requested.requireJoined(Optional.of(new BlobPage(3, ByteString.copyFromUtf8("a")))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> requested.requireJoined(Optional.of(new BlobPage(2, ByteString.EMPTY))))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
