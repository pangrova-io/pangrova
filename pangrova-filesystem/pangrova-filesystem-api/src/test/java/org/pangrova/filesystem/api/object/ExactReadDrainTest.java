package org.pangrova.filesystem.api.object;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExactReadDrainTest {
    @Test
    void failedBodyStillJoinsWhenItsOriginalResponseCloses() throws IOException {
        var proof = new ExactReadDrain();
        assertThat(proof.metadata(() -> "version-one")).isEqualTo("version-one");
        try (var body = proof.body(() -> new InputStream() {
            @Override
            public int read() throws IOException { throw new IOException("interrupted body"); }
        })) {
            assertThatThrownBy(body::read).isInstanceOf(IOException.class);
            assertThat(proof.allOperationsJoined()).isFalse();
        }
        assertThat(proof.allOperationsJoined()).isTrue();
    }

    @Test
    void failedCloseDoesNotJoinTheResponse() throws IOException {
        var proof = new ExactReadDrain();
        var body = proof.body(() -> new InputStream() {
            @Override
            public int read() { return -1; }

            @Override
            public void close() throws IOException { throw new IOException("close failed"); }
        });
        assertThatThrownBy(body::close).isInstanceOf(IOException.class).hasMessage("close failed");
        assertThatThrownBy(body::close).isInstanceOf(IOException.class).hasMessageContaining("did not confirm");
        assertThat(proof.allOperationsJoined()).isFalse();
    }

    @Test
    void failedOpenOrMetadataLeavesUnknownEvenAfterAnotherRequestJoins() throws IOException {
        var proof = new ExactReadDrain();
        assertThatThrownBy(() -> proof.body(() -> { throw new IOException("open failed"); }))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> proof.metadata(() -> { throw new IllegalStateException("HEAD failed"); }))
                .isInstanceOf(IllegalStateException.class);
        try (var body = proof.body(InputStream::nullInputStream)) {
            assertThat(body.read()).isEqualTo(-1);
        }
        assertThat(proof.allOperationsJoined()).isFalse();
    }
}
