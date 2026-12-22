package org.pangrova.client.http;

import org.junit.jupiter.api.Test;
import org.pangrova.transport.client.schema.ColumnDescriptor;

import org.pangrova.common.client.exception.PangrovaProtocolException;
import java.sql.Types;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MediaRefTest {
    private static final String MANIFEST = "af".repeat(32);

    @Test
    void distinguishesNullEmptyAndUnsignedBytes() {
        assertThat(MediaRef.decode(true, null, null, MANIFEST, 0, 0)).isEmpty();
        var empty = MediaRef.decode(false, 0L, "", MANIFEST, 0, 0).orElseThrow();
        assertThat(empty.checkedBytes(0, MANIFEST)).isEmpty();
        var page = MediaRef.decode(false, 3L, "/wA=", MANIFEST, 1, 2).orElseThrow();
        assertThat(page.checkedBytes(3, MANIFEST)).containsExactly((byte) 255, (byte) 0);
        assertThatThrownBy(() -> page.checkedBytes(4, MANIFEST)).isInstanceOf(PangrovaProtocolException.class);
        assertThatThrownBy(() -> page.checkedBytes(3, "00".repeat(32))).isInstanceOf(PangrovaProtocolException.class);
    }

    @Test
    void validatesTheTypedColumnContractBeforeReadingRows() {
        var absent = column("IS_NULL", Types.BOOLEAN, "BOOLEAN");
        var size = column("size_bytes", Types.BIGINT, "BIGINT");
        var payload = column("data_base64", Types.VARCHAR, "VARCHAR");
        var manifest = column("manifest_sha256", Types.VARCHAR, "VARCHAR");
        MediaRef.requireWindowColumns(List.of(absent, size, payload, manifest));
        var wrong = column("data_base64", Types.INTEGER, "INTEGER");
        assertThatThrownBy(() -> MediaRef.requireWindowColumns(
                List.of(absent, size, wrong, manifest)))
                .isInstanceOf(PangrovaProtocolException.class).hasMessageContaining("data_base64");
    }

    private static ColumnDescriptor column(String name, int type, String typeName) {
        return new ColumnDescriptor(name, type, typeName, 0, 0, true, Optional.empty(), Optional.empty());
    }

    @Test
    void rejectsMalformedOrInconsistentWindowsBeforeExposingBytes() {
        assertThatThrownBy(() -> MediaRef.decode(true, 0L, "", MANIFEST, 0, 0))
                .isInstanceOf(PangrovaProtocolException.class);
        assertThatThrownBy(() -> MediaRef.decode(true, null, null, null, 0, 0))
                .isInstanceOf(PangrovaProtocolException.class);
        assertThatThrownBy(() -> MediaRef.decode(false, 3L, null, MANIFEST, 0, 0))
                .isInstanceOf(PangrovaProtocolException.class);
        assertThatThrownBy(() -> MediaRef.decode(false, 3L, "/wA=", MANIFEST, 2, 2))
                .isInstanceOf(PangrovaProtocolException.class);
        assertThatThrownBy(() -> MediaRef.decode(false, 3L, "/wA=", MANIFEST, 0, 3))
                .isInstanceOf(PangrovaProtocolException.class);
        assertThatThrownBy(() -> MediaRef.decode(false, 3L, "....", MANIFEST, 0, 3))
                .isInstanceOf(PangrovaProtocolException.class);
        assertThatThrownBy(() -> MediaRef.decode(false, Long.MAX_VALUE, "/wA=", MANIFEST, Long.MAX_VALUE, 2))
                .isInstanceOf(PangrovaProtocolException.class);
    }
}
