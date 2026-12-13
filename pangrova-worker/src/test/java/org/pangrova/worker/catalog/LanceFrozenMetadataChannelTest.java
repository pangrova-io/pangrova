package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonWritableChannelException;
import java.util.ArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFrozenMetadataChannelTest {
    @Test
    void readsOnlyBoundedFrozenRangesAndKeepsTheirExactOffsetsAcrossSeeks() throws Exception {
        var offsets = new ArrayList<Long>();
        var buffers = new ArrayList<Integer>();
        CatalogLanceFinalizationOwner.FrozenReader reader = (index, position, window) -> {
            assertThat(index).isEqualTo(1);
            offsets.add(position);
            buffers.add(window.length);
            for (int i = 0; i < window.length; i++) window[i] = (byte) ((position + i) % 251);
        };
        int window = 64 * 1024;
        var body = ByteBuffer.allocate(window + 10);
        try (var channel = reader.open(1, body.capacity())) {
            assertThat(channel.read(body)).isEqualTo(window);
            assertThat(channel.read(body)).isEqualTo(10);
            assertThat(channel.read(ByteBuffer.allocate(1))).isEqualTo(-1);
            assertThat(channel.position(3).read(ByteBuffer.allocate(2))).isEqualTo(2);
            assertThat(channel.position()).isEqualTo(5);
            assertThatThrownBy(() -> channel.write(body)).isInstanceOf(NonWritableChannelException.class);
            assertThatThrownBy(() -> channel.position(-1)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(offsets).containsExactly(0L, (long) window, 3L);
        assertThat(buffers).containsExactly(window, 10, 2);
        assertThat(body.array()[window]).isEqualTo((byte) (window % 251));
        var closed = reader.open(0, 1);
        closed.close();
        assertThatThrownBy(() -> closed.read(ByteBuffer.allocate(1))).isInstanceOf(ClosedChannelException.class);
    }
}
