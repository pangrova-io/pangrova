package org.pangrova.connector.lance;

import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;

import java.util.List;
import java.util.Map;

/** Lance's durable column signatures adapt to the shared format-independent semantic FILE declaration. */
final class LanceFileDeclaration {
    private LanceFileDeclaration() {}

    static void requireExact(List<LanceColumn> columns, Map<String, String> properties) {
        FileColumnDeclaration.resolveShapes(columns.stream().map(column ->
                new FileColumnDeclaration.ColumnShape(column.name(), column.type(), column.signature())).toList(),
                properties);
    }
}
