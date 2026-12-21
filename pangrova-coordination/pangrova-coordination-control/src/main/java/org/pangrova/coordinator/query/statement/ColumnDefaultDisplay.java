package org.pangrova.coordinator.query.statement;

import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.ColumnValue;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.HexFormat;

/** Textual display of a selected scalar write default; absence is SQL NULL, not empty text. */
final class ColumnDefaultDisplay {
    private ColumnDefaultDisplay() {}

    static String value(ConnectorTableMetadata.Column column) {
        Object raw = column.writeDefault().map(ColumnValue::toRaw).orElse(null);
        if (raw == null) return null;
        if (raw instanceof byte[] bytes) return "0x" + HexFormat.of().formatHex(bytes);
        if (raw instanceof BigDecimal decimal) return decimal.toPlainString();
        if (raw instanceof LocalDateTime time && column.type() == PangrovaType.TIMESTAMP_TZ) {
            return time.toInstant(ZoneOffset.UTC).toString();
        }
        return raw.toString();
    }
}
