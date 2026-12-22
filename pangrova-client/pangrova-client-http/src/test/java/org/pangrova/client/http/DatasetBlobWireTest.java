package org.pangrova.client.http;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.dataset.DatasetBlobWindow;
import org.pangrova.common.client.exception.PangrovaProtocolException;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetBlobWireTest {
    private static final String MANIFEST = "a".repeat(64);
    private static final String SOURCE = "b".repeat(64);

    @Test
    void nullAndEmptyHaveDifferentExtentAndPayload() {
        var zero = new DatasetBlobWindow("blob", 1, 0, 0);
        var absent = DatasetBlobWire.read(wire(MANIFEST, true, "null", "null"), MANIFEST, zero);
        assertThat(absent.sizeBytes()).isNull();
        assertThat(absent.bytes()).isEmpty();
        var empty = DatasetBlobWire.read(wire(MANIFEST, false, "0", "\"\""), MANIFEST, zero);
        assertThat(empty.sourceManifestSha256()).isEqualTo(SOURCE);
        assertThat(empty.sizeBytes()).isZero();
        assertThat(empty.bytes().orElseThrow()).isEmpty();
    }

    @Test
    void requiresExactVersionAndJoinedWindowLength() {
        var selection = new DatasetBlobWindow("blob", 1, 1, 2);
        var result = DatasetBlobWire.read(wire(MANIFEST, false, "3", "\"AQI=\""), MANIFEST, selection);
        assertThat(result.bytes().orElseThrow()).containsExactly(1, 2);
        assertThatThrownBy(() -> DatasetBlobWire.read(wire(SOURCE, false, "3", "\"AQI=\""), MANIFEST, selection))
                .isInstanceOf(PangrovaProtocolException.class);
        assertThatThrownBy(() -> DatasetBlobWire.read(wire(MANIFEST, false, "3", "\"AQ==\""), MANIFEST, selection))
                .isInstanceOf(PangrovaProtocolException.class);
    }

    private static byte[] wire(String manifest, boolean cellNull, String size, String data) {
        return """
                {"manifestSha256":"%s","sourceManifestSha256":"%s","isNull":%s,"sizeBytes":%s,"dataBase64":%s}
                """.formatted(manifest, SOURCE, cellNull, size, data).getBytes(StandardCharsets.UTF_8);
    }
}
