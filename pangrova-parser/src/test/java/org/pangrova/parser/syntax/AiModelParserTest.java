package org.pangrova.parser.syntax;

import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.statement.AlterAiModelStatement;
import org.pangrova.parser.api.ast.statement.CreateAiModelStatement;
import org.pangrova.parser.api.enums.StatementType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AiModelParserTest {

    private final AntlrSqlParser parser = new AntlrSqlParser();

    @Test
    void parsesCreateAndAlterAiModelStatements() {
        CreateAiModelStatement create = (CreateAiModelStatement) parser.parse(
                "CREATE AI MODEL catalog_chat (kind = 'AI_COMPLETE', "
                        + "provider = 'openai-compatible', endpoint = 'https://example.test/v1', "
                        + "model = 'upstream', capabilities = 'text-generation', "
                        + "max_output_tokens = 1024, api_key_secret = 'vault://key')");
        assertThat(create.type()).isEqualTo(StatementType.CREATE_AI_MODEL);
        assertThat(create.modelName()).isEqualTo("catalog_chat");
        assertThat(create.properties()).containsEntry("kind", "AI_COMPLETE")
                .containsEntry("max_output_tokens", "1024")
                .containsEntry("model", "upstream");

        AlterAiModelStatement alter = (AlterAiModelStatement) parser.parse(
                "ALTER AI MODEL catalog_chat SET (expected_version = 0, max_batch_size = 8)");
        assertThat(alter.type()).isEqualTo(StatementType.ALTER_AI_MODEL);
        assertThat(alter.modelName()).isEqualTo("catalog_chat");
        assertThat(alter.properties()).containsEntry("expected_version", "0")
                .containsEntry("max_batch_size", "8");
    }

    @Test
    void rejectsDuplicateAiModelProperties() {
        assertThatThrownBy(() -> parser.parse(
                "CREATE AI MODEL catalog_chat (kind = 'AI_COMPLETE', kind = 'MULTIMODAL')"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate AI model property: kind");
        assertThatThrownBy(() -> parser.parse(
                "ALTER AI MODEL catalog_chat SET (max_batch_size = 8, max_batch_size = 16)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate AI model property: max_batch_size");
    }
}
