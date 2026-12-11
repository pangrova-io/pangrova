package org.pangrova.connector.api.data;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.enums.CdcRowKind;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.types.value.TypedRow;

import java.util.List;

/** A connector sink that preserves CDC row-kind semantics in one commit fragment. */
@Experimental
public interface ConnectorCdcPageSink extends ConnectorPageSink {

    void appendRow(TypedRow row, CdcRowKind kind);

    /**
     * Optional ordered key declaration from the sink's already validated target SDK schema.
     * This describes the target value domain; it is not a uniqueness, routing or publication proof.
     * An ordinary CDC sink need not supply a declaration.
     */
    default List<Column> targetKeyColumns() {
        return List.of();
    }
}
