package org.pangrova.common.client.query;

import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SqlSessionWireContractTest {
    private static final UUID ID = UUID.fromString("12345678-1234-1234-1234-123456789abc");
    private final com.fasterxml.jackson.databind.ObjectMapper json = JsonMapperFactory.create();

    @Test
    void statelessShapeIsUnchangedAndSelectedRevisionIsExact() throws Exception {
        var legacy = new SubmitQueryRequest("SELECT 1", Map.of("schema", "sales"));
        var legacyJson = json.valueToTree(legacy);
        assertThat(legacyJson.size()).isEqualTo(2);
        assertThat(json.readValue(json.writeValueAsBytes(legacy), SubmitQueryRequest.class)).isEqualTo(legacy);
        var selected = new SubmitQueryRequest("SELECT 1", Map.of(), new SqlSessionSelection(ID, 1));
        var selectedJson = json.valueToTree(selected);
        assertThat(selectedJson.path("sql_session").size()).isEqualTo(2);
        assertThat(selectedJson.path("sql_session").path("session_id").textValue()).isEqualTo(ID.toString());
        assertThat(selectedJson.path("sql_session").path("revision").longValue()).isEqualTo(1L);
        assertThat(json.readValue(json.writeValueAsBytes(selected), SubmitQueryRequest.class)).isEqualTo(selected);
        for (String revision : java.util.List.of("1.5", "true", json.writeValueAsString("1"), "null", "-1", "9223372036854775808")) {
            var input = """
                    {"query":"SELECT 1","session_properties":{},"sql_session":{"session_id":"%s","revision":%s}}
                    """.formatted(ID, revision);
            assertThatThrownBy(() -> json.readValue(input, SubmitQueryRequest.class))
                    .isInstanceOf(com.fasterxml.jackson.core.JsonProcessingException.class);
        }
        assertThatThrownBy(() -> json.readValue("""
                {"query":"SELECT 1","sql_session":{"session_id":"%s"}}
                """.formatted(ID), SubmitQueryRequest.class))
                .isInstanceOf(com.fasterxml.jackson.core.JsonProcessingException.class);
    }

    @Test
    void receiptRequiresExactIdentityAndAllFields() throws Exception {
        var receipt = new SqlSessionRevisionResponse(ID, 2, Map.of("locale", "zh-CN"), Instant.EPOCH);
        var encoded = json.valueToTree(receipt);
        assertThat(encoded.size()).isEqualTo(4);
        assertThat(json.readValue(json.writeValueAsBytes(receipt), SqlSessionRevisionResponse.class)).isEqualTo(receipt);
        assertThat(receipt.selection()).isEqualTo(new SqlSessionSelection(ID, 2));
        assertThatThrownBy(() -> json.readValue("""
                {"session_id":"%s","properties":{},"expires_at":"1970-01-01T00:00:00Z"}
                """.formatted(ID), SqlSessionRevisionResponse.class))
                .isInstanceOf(com.fasterxml.jackson.core.JsonProcessingException.class);
    }
}
