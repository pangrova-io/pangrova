package org.pangrova.streaming.format.canal;

import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.source.SourceRecord;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Positive FlatMessage fixtures serialized from Alibaba Canal's canal-1.1.8 release source
 * (protocol FlatMessage git blob 90f93af1a01bef20a6045738ab2ca3a762abd888).
 * Its LogEventConvert maps non-text binlog bytes into Latin-1 strings and declares JDBC BLOB.
 */
class CanalDeclaredBinaryTest {
    private static final byte[] CURRENT = {0, 0x7f, (byte) 0x80, (byte) 0xe9, (byte) 0xff};
    private static final byte[] OLD = {(byte) 0xa1, (byte) 0xfe};

    @Test
    void declaredBinaryAndOptionalMetadataRestoreExactBytesInBothImages() throws IOException {
        var event = decode("/canal/binary-update.json");
        assertThat(event.operation()).isEqualTo(CdcOperation.UPDATE);
        assertThat(event.before().get("id")).isEqualTo(2L);
        assertThat(event.before().get("payload")).isEqualTo(ByteBuffer.wrap(OLD));
        assertThat(event.after().get("payload")).isEqualTo(ByteBuffer.wrap(CURRENT));
        assertThat(event.before().get("fallback")).isEqualTo(ByteBuffer.wrap(CURRENT));
        assertThat(event.after().get("fallback")).isEqualTo(ByteBuffer.wrap(CURRENT));
        assertThat(event.after().get("empty")).isEqualTo(ByteBuffer.allocate(0));
        assertThat(event.after().get("absent_value")).isNull();
        assertThat(event.after().get("note")).isEqualTo("中文 café");
        assertThat(event.after().get("raw_text")).isEqualTo("café");
    }

    @Test
    void ordinaryDeleteImageRestoresBytesBeforeSinkConversion() throws IOException {
        var event = decode("/canal/binary-delete.json");
        assertThat(event.operation()).isEqualTo(CdcOperation.DELETE);
        assertThat(event.before().get("payload")).isEqualTo(ByteBuffer.wrap(CURRENT));
        assertThat(event.after()).isNull();
    }

    private static CdcEnvelope decode(String path) throws IOException {
        try (var fixture = Objects.requireNonNull(CanalDeclaredBinaryTest.class.getResourceAsStream(path))) {
            return new CanalJsonConverter().decode(new SourceRecord("fixture", 0, 1,
                    new byte[] {1}, fixture.readAllBytes(), 0)).envelopes().get(0);
        }
    }
}
