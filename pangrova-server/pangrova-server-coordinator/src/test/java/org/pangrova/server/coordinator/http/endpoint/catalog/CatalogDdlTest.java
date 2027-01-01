package org.pangrova.server.coordinator.http.endpoint.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.parser.api.ast.CreateCatalogStatement;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.statement.AlterCatalogStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogDdlTest {
    @Test
    void bindsTheOriginalDeploymentAndKeepsQuotedTextInOneLiteral() {
        var parser = new AntlrSqlParser();
        String value = "O'Brien";
        var sql = CatalogDdl.create("lake", Map.of("connector", "iceberg", "owner", value));
        var create = (CreateCatalogStatement) parser.parse(sql);
        assertThat(create.name()).isEqualTo("lake");
        assertThat(create.properties()).containsEntry("owner", Literal.ofString(value));
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("comment", "old"), "", Set.of("tenant"), "original", 4);
        var commands = new ArrayList<String>();
        var response = CatalogDdl.alter(commands::add, descriptor, Map.of("owner", value), List.of("comment", "other"));
        assertThat(response.removed()).containsExactly("comment");
        assertThat(response.missing()).containsExactly("other");
        assertThat(commands).hasSize(1);
        var alter = (AlterCatalogStatement) parser.parse(commands.get(0));
        assertThat(alter.properties()).containsEntry("pangrova.expected-deployment", Literal.ofString("original/4"));
        assertThat(alter.properties().get("comment").isNull()).isTrue();
        assertThat(alter.properties()).containsEntry("owner", Literal.ofString(value));
    }

    @Test
    void privateConfigurationDoesNotEnterRequestsOrResponses() {
        var supplied = Map.of("connector", "iceberg", "s3.secret-access-key", "private",
                "warehouse", "s3://bucket/root?token=private");
        assertThat(CatalogDdl.visible(supplied)).containsOnlyKeys("connector");
        assertThatThrownBy(() -> CatalogDdl.create("lake", supplied))
                .isInstanceOf(IllegalArgumentException.class).hasMessageNotContaining("private");
    }
}
