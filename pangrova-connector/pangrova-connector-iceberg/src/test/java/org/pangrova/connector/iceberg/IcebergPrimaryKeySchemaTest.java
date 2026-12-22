package org.pangrova.connector.iceberg;

import org.apache.iceberg.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.iceberg.schema.IcebergSchemaBuilder;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergPrimaryKeySchemaTest {
    private static final List<ConnectorTableMetadata.Column> COLUMNS = List.of(
            new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
            new ConnectorTableMetadata.Column("category", PangrovaType.VARCHAR),
            new ConnectorTableMetadata.Column("amount", PangrovaType.BIGINT));

    @Test
    void declaredPrimaryKeyBecomesRequiredIcebergIdentifierFields() {
        Schema schema = IcebergSchemaBuilder.buildIcebergSchema(COLUMNS, Map.of("primary-key", "id"));

        assertThat(schema.identifierFieldIds()).containsExactly(1);
        assertThat(schema.findField("id").isRequired()).isTrue();
        assertThat(schema.findField("category").isOptional()).isTrue();
        assertThat(schema.findField("amount").isOptional()).isTrue();
    }

    @Test
    void rejectsUndeclaredOrDuplicatePrimaryKeyColumns() {
        assertThatThrownBy(() -> IcebergSchemaBuilder.buildIcebergSchema(COLUMNS, Map.of("primary-key", "missing")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("not declared");
        assertThatThrownBy(() -> IcebergSchemaBuilder.buildIcebergSchema(COLUMNS, Map.of("primary-key", "id,id")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Invalid primary-key");
    }
}
