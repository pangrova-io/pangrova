package org.pangrova.filesystem.api.object;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExactUploadStreamTest {
    @Test
    void exposesOnlyTheBorrowedDeclaredWindow() throws IOException {
        var source = new ByteArrayInputStream(new byte[]{1, 2, 3});
        try (var input = new ExactUploadStream(source, 2)) {
            assertThat(input.markSupported()).isFalse();
            assertThatThrownBy(input::reset).isInstanceOf(IOException.class);
            assertThat(input.skip(1)).isZero();
            assertThat(input.readAllBytes()).containsExactly(1, 2);
            input.requireConsumed();
            assertThat(input.read()).isEqualTo(-1);
        }
        assertThat(source.read()).isEqualTo(3);
    }

    @Test
    void shortWindowAndUnconsumedInputCannotBeAcknowledged() throws IOException {
        try (var input = new ExactUploadStream(new ByteArrayInputStream(new byte[]{1}), 2)) {
            assertThat(input.read()).isEqualTo(1);
            assertThatThrownBy(input::requireConsumed).isInstanceOf(EOFException.class);
            assertThatThrownBy(() -> input.read(new byte[4])).isInstanceOf(EOFException.class);
            assertThatThrownBy(input::read).isInstanceOf(EOFException.class);
        }
        try (var input = new ExactUploadStream(InputStream.nullInputStream(), 0)) {
            assertThat(input.read(new byte[1], 0, 0)).isZero();
            assertThat(input.read()).isEqualTo(-1);
            input.requireConsumed();
        }
    }

    @Test
    void boundsEachReadEvenIfSdkRequestsALargeBuffer() throws IOException {
        var source = new ByteArrayInputStream(new byte[256 * 1024]) {
            @Override public synchronized int read(byte[] buffer, int offset, int count) {
                assertThat(count).isLessThanOrEqualTo(64 * 1024);
                return super.read(buffer, offset, count);
            }
        };
        byte[] buffer = new byte[256 * 1024];
        Arrays.fill(buffer, (byte) 1);
        try (var input = new ExactUploadStream(source, buffer.length)) {
            assertThat(input.read(buffer)).isEqualTo(64 * 1024);
            assertThat(input.read(buffer)).isEqualTo(64 * 1024);
            assertThat(input.read(buffer)).isEqualTo(64 * 1024);
            assertThat(input.read(buffer)).isEqualTo(64 * 1024);
            input.requireConsumed();
        }
    }
}
