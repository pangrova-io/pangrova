package org.pangrova.coordinator.indexing;

import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.protocol.v2.ExecutionMode;

import java.util.List;

/** Physical index generations cannot stand in for an independently published generated-value overlay. */
public final class PhysicalIndexColumnAuthority {
    private PhysicalIndexColumnAuthority() {}

    /** The original selected declaration must prove that every indexed column is physically stored. */
    public static boolean supports(ConnectorReadSelection selected, List<String> columns) {
        try {
            var fields = selected.schemaIdentity().orElseThrow().fields();
            var definitions = GeneratedColumnMetadataCodec.decode(selected.declaration().requireExactDeclaration()
                    .properties());
            var actual = columns.stream().map(column -> IndexSchemaFingerprint.resolveColumn(column, fields).name())
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            return definitions.getDefinitionsList().stream()
                    .filter(definition -> definition.getExecutionMode() == ExecutionMode.EXECUTION_MODE_ASYNC)
                    .filter(definition -> actual.stream().anyMatch(column ->
                            column.equalsIgnoreCase(definition.getTargetColumn())))
                    .map(definition -> IndexSchemaFingerprint.resolveColumn(
                            definition.getTargetColumn(), fields).name())
                    .noneMatch(actual::contains);
        } catch (IllegalArgumentException | IllegalStateException
                | java.util.NoSuchElementException invalid) {
            return false; // Missing or corrupt selected generated-column declarations are not physical authority.
        }
    }

    /** A repeated physical source token cannot hide incompatible captured generated-column semantics. */
    public static boolean sameGeneratedDeclaration(ConnectorReadSelection first, ConnectorReadSelection second) {
        try {
            return GeneratedColumnMetadataCodec.decode(first.declaration().requireExactDeclaration().properties())
                    .equals(GeneratedColumnMetadataCodec.decode(
                            second.declaration().requireExactDeclaration().properties()));
        } catch (IllegalArgumentException | IllegalStateException invalid) {
            return false;
        }
    }
}
