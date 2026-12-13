package org.pangrova.client.jdbc;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.sql.SQLDataException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PangrovaMediaRefTest {
    private static final String MANIFEST = "af".repeat(32);

    @Test
    void distinguishesNullEmptyAndUnsignedBytes() throws SQLException {
        assertThat(PangrovaMediaRef.decode(true, null, null, MANIFEST, 0, 0)).isEmpty();
        var empty = PangrovaMediaRef.decode(false, 0L, "", MANIFEST, 0, 0).orElseThrow();
        assertThat(empty.checkedBytes(0, MANIFEST)).isEmpty();
        var page = PangrovaMediaRef.decode(false, 3L, "/wA=", MANIFEST, 1, 2).orElseThrow();
        assertThat(page.checkedBytes(3, MANIFEST)).containsExactly((byte) 255, (byte) 0);
        assertThatThrownBy(() -> page.checkedBytes(4, MANIFEST)).isInstanceOf(SQLDataException.class);
        assertThatThrownBy(() -> page.checkedBytes(3, "00".repeat(32))).isInstanceOf(SQLDataException.class);
    }

    @Test
    void rejectsMalformedOrInconsistentWindowsBeforeExposingBytes() {
        assertThatThrownBy(() -> PangrovaMediaRef.decode(true, 0L, "", MANIFEST, 0, 0))
                .isInstanceOf(SQLDataException.class);
        assertThatThrownBy(() -> PangrovaMediaRef.decode(true, null, null, null, 0, 0))
                .isInstanceOf(SQLDataException.class);
        assertThatThrownBy(() -> PangrovaMediaRef.decode(false, 3L, null, MANIFEST, 0, 0))
                .isInstanceOf(SQLDataException.class);
        assertThatThrownBy(() -> PangrovaMediaRef.decode(false, 3L, "/wA=", MANIFEST, 2, 2))
                .isInstanceOf(SQLDataException.class);
        assertThatThrownBy(() -> PangrovaMediaRef.decode(false, 3L, "/wA=", MANIFEST, 0, 3))
                .isInstanceOf(SQLDataException.class);
        assertThatThrownBy(() -> PangrovaMediaRef.decode(false, 3L, "....", MANIFEST, 0, 3))
                .isInstanceOf(SQLDataException.class);
        assertThatThrownBy(() -> PangrovaMediaRef.decode(false, Long.MAX_VALUE, "/wA=", MANIFEST, Long.MAX_VALUE, 2))
                .isInstanceOf(SQLDataException.class);
    }
}
