package org.pangrova.client.http;

import org.pangrova.common.client.metadata.MetadataColumnInfo;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.client.exception.PangrovaProtocolException;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogMetadataParserTest {
    @Test
    void nullTableResponseIsAProtocolFailureNotANullPointer() {
        assertThatThrownBy(() -> CatalogMetadataParser.parseColumns(null))
                .isInstanceOf(PangrovaProtocolException.class)
                .satisfies(error -> assertThat(((PangrovaProtocolException) error).errorCode())
                        .isEqualTo("INVALID_CATALOG_METADATA_RESPONSE"));
    }

    @Test
    void readsExactSelectedSchemaAndRequiredFlag() throws Exception {
        var response = json("""
                {"pangrova-metadata":{"currentSchemaId":7,"schemas":[
                  {"schemaId":6,"fields":[{"id":1,"name":"old","type":"BIGINT","required":false}]},
                  {"schemaId":7,"fields":[{"id":2,"name":"embedding","type":"VECTOR(3)","required":true}]}
                ]}}
                """);
        assertThat(CatalogMetadataParser.parseColumns(response))
                .containsExactly(new MetadataColumnInfo(2, "embedding", "VECTOR(3)", true));
    }

    @Test
    void unpublishedFieldIdentityAndNullabilityStayAbsent() throws Exception {
        var response = json("""
                {"pangrova-metadata":{"currentSchemaId":0,"schemas":[
                  {"schemaId":0,"fields":[{"id":null,"name":"payload","type":"BLOB","required":null}]}
                ]}}
                """);
        assertThat(CatalogMetadataParser.parseColumns(response))
                .containsExactly(new MetadataColumnInfo(null, "payload", "BLOB", null));
    }

    @Test
    void readsOptionalField() throws Exception {
        var response = json("""
                {"pangrova-metadata":{"currentSchemaId":0,"schemas":[
                  {"schemaId":0,"fields":[{"id":1,"name":"payload","type":"BLOB","required":false}]}
                ]}}
                """);
        assertThat(CatalogMetadataParser.parseColumns(response))
                .containsExactly(new MetadataColumnInfo(1, "payload", "BLOB", false));
    }

    @Test
    void wronglyTypedFieldIdentityAndNullabilityAreProtocolFailures() throws Exception {
        for (String field : List.of(
                "{\"id\":\"2\",\"name\":\"x\",\"type\":\"BIGINT\",\"required\":true}",
                "{\"id\":2,\"name\":\"x\",\"type\":\"BIGINT\",\"required\":\"yes\"}",
                "{\"name\":\"x\",\"type\":\"BIGINT\",\"required\":true}",
                "{\"id\":2,\"name\":\"x\",\"type\":\"BIGINT\"}")) {
            var response = json("{\"pangrova-metadata\":{\"currentSchemaId\":0,\"schemas\":[{\"schemaId\":0,\"fields\":["
                    + field + "]}]}}");
            assertThatThrownBy(() -> CatalogMetadataParser.parseColumns(response))
                    .as(field).isInstanceOf(PangrovaProtocolException.class);
        }
    }

    @Test
    void unpublishedSchemaIdentifiersSelectTheSoleDeclaredSchema() throws Exception {
        var response = json("""
                {"pangrova-metadata":{"currentSchemaId":null,"schemas":[
                  {"schemaId":null,"fields":[{"id":2,"name":"embedding","type":"VECTOR(3)","required":true}]}
                ]}}
                """);
        assertThat(CatalogMetadataParser.parseColumns(response))
                .containsExactly(new MetadataColumnInfo(2, "embedding", "VECTOR(3)", true));
    }

    @Test
    void unpublishedSchemaIdentifiersCannotSelectAmongSeveralSchemas() throws Exception {
        for (String body : List.of(
                """
                {"pangrova-metadata":{"currentSchemaId":null,"schemas":[
                  {"schemaId":null,"fields":[]},{"schemaId":null,"fields":[]}
                ]}}
                """,
                "{\"pangrova-metadata\":{\"currentSchemaId\":7,\"schemas\":[{\"schemaId\":null,\"fields\":[]}]}}")) {
            assertThatThrownBy(() -> CatalogMetadataParser.parseColumns(json(body)))
                    .as(body).isInstanceOf(PangrovaProtocolException.class);
        }
    }

    @Test
    void malformedTableMetadataCannotBecomeEmptyOrPartialColumns() throws Exception {
        for (String body : List.of("{}", "[]", "{\"pangrova-metadata\":null}",
                "{\"metadata\":{\"format-version\":2,\"table-uuid\":\"u\",\"current-schema-id\":0}}",
                "{\"pangrova-metadata\":{\"currentSchemaId\":\"7\",\"schemas\":[]}}",
                "{\"pangrova-metadata\":{\"currentSchemaId\":7,\"schemas\":[]}}",
                """
                {"pangrova-metadata":{"currentSchemaId":7,"schemas":[{"schemaId":7,"fields":[
                  {"id":2,"name":"good","type":"BIGINT","required":true},
                  {"id":3,"name":"bad","type":"BIGINT"}
                ]}]}}
                """,
                """
                {"pangrova-metadata":{"currentSchemaId":7,"schemas":[
                  {"schemaId":7,"fields":[]},{"schemaId":7,"fields":[]}
                ]}}
                """)) {
            var response = json(body);
            assertThatThrownBy(() -> CatalogMetadataParser.parseColumns(response))
                    .as(body).isInstanceOf(PangrovaProtocolException.class);
        }
    }

    @Test
    void malformedIdentifiersAndNamespacesAreProtocolFailures() throws Exception {
        for (String body : List.of("{}", "{\"identifiers\":[{}]}",
                "{\"identifiers\":[{\"namespace\":[],\"name\":\"x\"}]}",
                "{\"identifiers\":[{\"namespace\":[\"catalog\"],\"name\":null}]}")) {
            var response = json(body);
            assertThatThrownBy(() -> CatalogMetadataParser.parseTables(response))
                    .as(body).isInstanceOf(PangrovaProtocolException.class);
        }
        assertThatThrownBy(() -> CatalogMetadataParser.parseCatalogs(null))
                .isInstanceOf(PangrovaProtocolException.class);
        assertThatThrownBy(() -> CatalogMetadataParser.parseSchemas(json("{\"namespaces\":[[\"other\",\"s\"]]}"),
                "catalog")).isInstanceOf(PangrovaProtocolException.class);
    }

    private static JsonNode json(String body) throws Exception {
        return JsonMapperFactory.create().readTree(body);
    }
}
