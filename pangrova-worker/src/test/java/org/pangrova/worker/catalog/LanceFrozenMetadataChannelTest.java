package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin.RemappedIndex;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;

import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonWritableChannelException;
import java.util.ArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFrozenMetadataChannelTest {
    @Test
    void indexOrdinalsAreBoundToTheExactFrozenRosterAndItsOwnByteLimit() throws Exception {
        var segment = java.util.UUID.randomUUID();
        var prefix = "s3://bucket/table/_indices/" + segment + "/";
        var left = new Output(prefix + "a.lance", 17, "a".repeat(64));
        var right = new Output(prefix + "b.lance", 9L * 1024 * 1024, "b".repeat(64));
        var roster = new RemappedIndex(segment, 1, java.util.List.of(left, right));
        CatalogLanceFinalizationOwner.FrozenReader reader = (ordinal, offset, window) -> {
            assertThat(ordinal).isEqualTo(3);
            assertThat(offset).isEqualTo(right.bytes() - 1);
            assertThat(window).hasSize(1);
            window[0] = 42;
        };
        try (var member = LanceFrozenMetadataChannel.indexed(reader, 3, right, roster)) {
            var result = ByteBuffer.allocate(2);
            assertThat(member.position(right.bytes() - 1).read(result)).isOne();
            assertThat(result.get(0)).isEqualTo((byte) 42);
            assertThat(member.read(result)).isEqualTo(-1);
        }
        assertThatThrownBy(() -> reader.open(2, 17)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> reader.open(0, right.bytes())).isInstanceOf(IllegalArgumentException.class);
        for (int ordinal : new int[]{1, 2, 4}) {
            assertThatThrownBy(() -> LanceFrozenMetadataChannel.indexed(reader, ordinal, right, roster))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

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
