package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;

/** Neutral immutable event table declaration; actual physical schema and primary key are observed by the format. */
@Experimental
public final class RealtimeCdcEventSchema {
    private static final List<Column> COLUMNS = List.of(
            new Column("event_id", PangrovaType.VARCHAR, false),
            new Column("source_provider", PangrovaType.VARCHAR, false),
            new Column("source_incarnation", PangrovaType.VARCHAR, false),
            new Column("topic", PangrovaType.VARCHAR, false),
            new Column("partition", PangrovaType.INTEGER, false),
            new Column("offset", PangrovaType.BIGINT, false),
            new Column("decode_ordinal", PangrovaType.INTEGER, false),
            new Column("operation", PangrovaType.VARCHAR, false),
            new Column("before_image", PangrovaType.VARBINARY, true),
            new Column("after_image", PangrovaType.VARBINARY, true),
            new Column("source_table", PangrovaType.VARCHAR, false),
            new Column("source_schema_sha256", PangrovaType.VARCHAR, false),
            new Column("source_record_sha256", PangrovaType.VARCHAR, false));

    private RealtimeCdcEventSchema() {}

    public static List<Column> columns() { return COLUMNS; }

    public static List<String> names() { return COLUMNS.stream().map(Column::name).toList(); }

    public record Column(String name, PangrovaType type, boolean nullable) { }
}
