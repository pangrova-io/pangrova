package org.pangrova.protocol.shuffle.codec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.security.MessageDigest;
import java.nio.ByteBuffer;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.Checksum;

class CanonicalBatchChunksTest {

    @Test
    void splitsWideBatchWithCompleteAndPerChunkIntegrity() throws Exception {
        byte[] batch = new byte[CanonicalBatchChunks.MAX_CHUNK_BYTES + 17];
        for (int index = 0; index < batch.length; index++) {
            batch[index] = (byte) index;
        }
        Checksum batchChecksum = CanonicalBatchChunks.sha256(batch);

        var first = CanonicalBatchChunks.chunk(batch, 4, 0, 2, batchChecksum);
        var second = CanonicalBatchChunks.chunk(batch, 4, 1, 2, batchChecksum);

        assertThat(first.getData().size())
                .isEqualTo(CanonicalBatchChunks.MAX_CHUNK_BYTES);
        assertThat(second.getData().size()).isEqualTo(17);
        assertThat(first.getBatchSequence()).isEqualTo(4);
        assertThat(second.getChunkIndex()).isEqualTo(1);
        assertThat(first.getBatchSizeBytes()).isEqualTo(batch.length);
        assertThat(first.getBatchChecksum()).isEqualTo(batchChecksum);
        assertThat(second.getBatchChecksum()).isEqualTo(batchChecksum);
        assertThat(first.getChunkChecksum().getDigest().toByteArray())
                .isEqualTo(MessageDigest.getInstance("SHA-256")
                        .digest(first.getData().toByteArray()));
    }

    @Test
    void rejectsEmptyAndInconsistentChunkIdentity() {
        assertThatThrownBy(() -> CanonicalBatchChunks.chunkCount(new byte[0]))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] batch = new byte[]{1};
        assertThatThrownBy(() -> CanonicalBatchChunks.chunk(
                batch, 0, 1, 1, CanonicalBatchChunks.sha256(batch)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsBatchChecksumsOutsideCanonicalSha256Contract() {
        byte[] batch = new byte[]{10, 20, 30};
        var correct = CanonicalBatchChunks.sha256(batch);
        var buffer = ByteBuffer.wrap(new byte[]{99, 10, 20, 30}).position(1);
        for (var checksum : List.of(Checksum.getDefaultInstance(),
                correct.toBuilder().clearAlgorithm().build(),
                correct.toBuilder().setAlgorithmValue(127).build(),
                correct.toBuilder().clearDigest().build(),
                correct.toBuilder().setDigest(com.google.protobuf.ByteString.copyFrom(new byte[31])).build(),
                correct.toBuilder().setDigest(com.google.protobuf.ByteString.copyFrom(new byte[33])).build())) {
            assertThatThrownBy(() -> CanonicalBatchChunks.chunk(batch, 2, 0, 1, checksum))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("checksum");
            assertThatThrownBy(() -> CanonicalBatchChunks.chunk(buffer, 2, 0, 1, checksum))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("checksum");
            assertThat(buffer.position()).isEqualTo(1);
        }
        assertThatThrownBy(() -> CanonicalBatchChunks.chunk(batch, 2, 0, 1, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CanonicalBatchChunks.chunk(buffer, 2, 0, 1, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(CanonicalBatchChunks.chunk(batch, 2, 0, 1, correct))
                .isEqualTo(CanonicalBatchChunks.chunk(buffer, 2, 0, 1, correct));
        assertThat(buffer.position()).isEqualTo(1);
    }

    @Test
    void chunksDirectBufferWithoutChangingCallerPosition() {
        int batchSize = CanonicalBatchChunks.MAX_CHUNK_BYTES + 11;
        ByteBuffer direct = ByteBuffer.allocateDirect(batchSize + 4);
        direct.position(4);
        for (int index = 0; index < batchSize; index++) {
            direct.put((byte) (index * 31));
        }
        direct.flip().position(4);
        int originalPosition = direct.position();
        int originalLimit = direct.limit();

        Checksum checksum = CanonicalBatchChunks.sha256(direct);
        var first = CanonicalBatchChunks.chunk(direct, 0, 0, 2, checksum);
        var second = CanonicalBatchChunks.chunk(direct, 0, 1, 2, checksum);

        assertThat(first.getData().size()).isEqualTo(CanonicalBatchChunks.MAX_CHUNK_BYTES);
        assertThat(second.getData().size()).isEqualTo(11);
        assertThat(direct.position()).isEqualTo(originalPosition);
        assertThat(direct.limit()).isEqualTo(originalLimit);
    }
}
