package org.pangrova.connector.api.metadata.table;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.FileColumnStorageMode;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.util.List;
import java.util.Map;
import java.util.OptionalInt;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FileColumnDeclarationTest {
    private static final String FILE = FileColumnDeclaration.COLUMN_PREFIX;
    private static final String STORAGE = FileColumnDeclaration.STORAGE_PREFIX;

    @Test
    void exactSemanticMarkersDistinguishManagedLegacyExternalAndOrdinaryIdenticalStructs() {
        var metadata = declaration(List.of(file("plain"), file("external"), file("managed"), file("third")),
                Map.of(FILE + "external", "true", FILE + "managed", "TRUE", STORAGE + "managed", "managed",
                        FILE + "third", "true", STORAGE + "third", "EXTERNAL"));
        assertThat(metadata.fileColumns()).containsExactly(
                new FileColumnDeclaration("external", FileColumnStorageMode.EXTERNAL),
                new FileColumnDeclaration("managed", FileColumnStorageMode.MANAGED),
                new FileColumnDeclaration("third", FileColumnStorageMode.EXTERNAL));
        assertThat(declaration(List.of(file("plain")), Map.of()).fileColumns()).isEmpty();
    }

    @Test
    void malformedSemanticPropertiesNeverFabricateFileOwnership() {
        var columns = List.of(file("payload"), new ConnectorTableMetadata.Column("scalar", PangrovaType.BIGINT),
                new ConnectorTableMetadata.Column("untyped", PangrovaType.STRUCT));
        for (var properties : List.of(Map.of(FILE + "missing", "true"), Map.of(FILE + "scalar", "true"),
                Map.of(FILE + "untyped", "true"), Map.of(FILE + "Payload", "true"),
                Map.of(STORAGE + "payload", "MANAGED"), Map.of(FILE + "payload", "false"),
                Map.of(FILE + "payload", "true", STORAGE + "payload", "unknown"))) {
            assertThatThrownBy(() -> declaration(columns, properties).fileColumns())
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("canonical FILE");
        }
        assertThatThrownBy(() -> declaration(List.of(file("payload"), file("payload")), Map.of()).fileColumns())
                .hasMessageContaining("Duplicate column names");
    }

    @Test
    void selectedStorageRequiresExactCorrespondenceWithTheSelectedColumnShape() {
        var columns = List.of(file("payload"), file("ordinary"),
                new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT));
        var managed = new FileColumnDeclaration("payload", FileColumnStorageMode.MANAGED);
        assertThat(FileColumnDeclaration.selectedStorage(columns, List.of(managed)))
                .containsExactlyEntriesOf(Map.of("payload", FileColumnStorageMode.MANAGED));
        for (String invalid : List.of("missing", "Payload", "id")) {
            assertThatThrownBy(() -> FileColumnDeclaration.selectedStorage(columns,
                    List.of(new FileColumnDeclaration(invalid, FileColumnStorageMode.EXTERNAL))))
                    .hasMessageContaining("canonical FILE");
        }
        assertThatThrownBy(() -> FileColumnDeclaration.selectedStorage(columns, List.of(managed, managed)))
                .hasMessageContaining("Duplicate FILE declaration");
    }

    private static ConnectorTableMetadata.Column file(String name) {
        return new ConnectorTableMetadata.Column(name, PangrovaType.STRUCT, OptionalInt.empty(),
                PangrovaTypeConverter.fromSqlTypeName("FILE"));
    }

    private static ConnectorTableMetadata declaration(List<ConnectorTableMetadata.Column> columns,
            Map<String, String> properties) {
        return new ConnectorTableMetadata(new SchemaTableName("db", "corpus"),
                columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, properties);
    }
}
