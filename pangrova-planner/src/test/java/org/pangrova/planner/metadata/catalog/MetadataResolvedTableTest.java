package org.pangrova.planner.metadata.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.RelationName;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetadataResolvedTableTest {
    @Test
    void derivedMetadataRetainsThePhysicalBaseAndDeclaredKind() {
        var base = new QualifiedTableName("lake", "db", "t");
        var partitions = new PlanningRelationAuthority(base, RelationName.metadata("t", MetadataTableKind.PARTITIONS));
        var entries = new SchemaTableName("db", "t$entries");
        var kind = Optional.of(MetadataTableKind.ENTRIES);
        assertThat(partitions.derivedMetadata(entries, kind)).contains(
                new PlanningRelationAuthority(base, RelationName.metadata("t", MetadataTableKind.ENTRIES)));
        assertThat(partitions.derivedMetadata(new SchemaTableName("db", "t$partitions"), Optional.empty()))
                .contains(partitions);
        assertThat(partitions.derivedMetadata(entries, Optional.empty())).isEmpty();
        assertThat(PlanningRelationAuthority.physical(base).derivedMetadata(entries, kind)).isEmpty();
        for (var wrong : List.of(new SchemaTableName("other", "t$entries"), new SchemaTableName("db", "u$entries"),
                new SchemaTableName("db", "t$snapshots"))) {
            assertThatThrownBy(() -> partitions.derivedMetadata(wrong, kind))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("typed base and kind");
        }
    }

    @Test
    void unwrapRetainsTheExactImmutablePlanningDeclaration() {
        var properties = new java.util.HashMap<String, String>();
        properties.put("declaration", "original");
        var metadata = new ConnectorTableMetadata(new SchemaTableName("schema", "table"), List.of("id"),
                List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)), properties);
        var table = new MetadataResolvedTable(metadata);
        properties.put("declaration", "changed");

        assertThat(table.unwrap(ConnectorTableMetadata.class)).isSameAs(metadata);
        assertThat(table.unwrap(ConnectorTableMetadata.class).properties()).containsEntry("declaration", "original");
        assertThat(table.unwrap(MetadataResolvedTable.class)).isSameAs(table);
        assertThat(table.unwrap(String.class)).isNull();
        assertThat(table.getStatistic().getRowCount()).isNull();
    }

    @Test
    void rejectsMissingDeclaration() {
        assertThatThrownBy(() -> new MetadataResolvedTable(null)).isInstanceOf(NullPointerException.class)
                .hasMessageContaining("metadata");
    }
}
