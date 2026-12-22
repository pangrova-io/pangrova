package org.pangrova.batch.codec;

import org.junit.jupiter.api.Test;
import org.pangrova.batch.api.page.Page;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Existing integer wire representation remains exact for canonical narrow SDK scalars. */
class ConnectorBinaryPageCodecCanonicalIntegerTest {
    private static Page row(ColumnValue value) {
        return new Page(List.of("v"), List.of(TypedRow.of(Map.of("v", value))));
    }

    @Test
    void canonicalNarrowIntegersPreserveExistingIntWireTag() {
        assertThat(ConnectorBinaryPageCodec.supportsRawClass(Integer.class)).isTrue();
        assertThat(ConnectorBinaryPageCodec.supportsRawClass(Float.class)).isFalse();
        assertThat(ConnectorBinaryPageCodec.supportsRawClass(java.time.LocalDateTime.class)).isFalse();
        for (Number value : List.of((byte) -7, (byte) 91, (short) -300, (short) 1200)) {
            var expected = new ColumnValue.IntValue(value.intValue());
            assertThat(ColumnValue.of(value)).isEqualTo(expected);
            try (var encoded = ConnectorBinaryPageCodec.fromPage(row(ColumnValue.of(value)));
                    var canonical = ConnectorBinaryPageCodec.fromPage(row(expected))) {
                assertThat(encoded.serializedBatch()).isEqualTo(canonical.serializedBatch());
                assertThat(ConnectorBinaryPageCodec.toPage(encoded).rows().get(0).getRaw("v"))
                        .isEqualTo(value.intValue());
            }
        }
    }

}
