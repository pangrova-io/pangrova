package org.pangrova.client.jdbc;

import org.junit.jupiter.api.Test;
import org.pangrova.transport.client.schema.ColumnDescriptor;

import java.sql.SQLException;
import java.sql.SQLDataException;
import java.sql.Types;
import java.util.List;
import java.util.Optional;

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
    void validatesTheTypedColumnContractBeforeReadingRows() throws SQLException {
        var absent = column("IS_NULL", Types.BOOLEAN, "BOOLEAN");
        var size = column("size_bytes", Types.BIGINT, "BIGINT");
        var payload = column("data_base64", Types.VARCHAR, "VARCHAR");
        var manifest = column("manifest_sha256", Types.VARCHAR, "VARCHAR");
        PangrovaMediaRef.requireWindowColumns(new PangrovaResultSetMetaData(List.of(absent, size, payload, manifest)));
        var wrong = column("data_base64", Types.INTEGER, "INTEGER");
        assertThatThrownBy(() -> PangrovaMediaRef.requireWindowColumns(
                new PangrovaResultSetMetaData(List.of(absent, size, wrong, manifest))))
                .isInstanceOf(SQLDataException.class).hasMessageContaining("data_base64");
    }

    private static ColumnDescriptor column(String name, int type, String typeName) {
        return new ColumnDescriptor(name, type, typeName, 0, 0, true, Optional.empty(), Optional.empty());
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
