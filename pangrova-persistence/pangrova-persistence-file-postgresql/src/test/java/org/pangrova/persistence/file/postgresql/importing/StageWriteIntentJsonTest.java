package org.pangrova.persistence.file.postgresql.importing;

import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.persistence.file.api.importing.StageImportStore.StageWriteIntent;

import static org.assertj.core.api.Assertions.assertThat;

class StageWriteIntentJsonTest {
    @Test
    void previouslyPersistedJsonIsReadableAndKeepsItsShape() throws Exception {
        var mapper = JsonMapperFactory.create();
        String digest = "ab".repeat(32);
        String previous = """
                {"childExecutionId":"child","destinationTableId":"destination","catalogName":"catalog",
                 "schemaName":"public","tableName":"files","fileColumn":"attachment","physicalTableId":"physical",
                 "catalogIncarnation":"deployment","catalogRevision":2,"baseVersion":1,
                 "rowManifestSha256":"%s","sqlSha256":"%s","expectedRows":3}
                """.formatted(digest, digest);
        StageWriteIntent intent = mapper.readValue(previous, StageWriteIntent.class);
        assertThat(intent.expectedRows()).isEqualTo(3);
        assertThat(mapper.readTree(mapper.writeValueAsBytes(intent))).isEqualTo(mapper.readTree(previous));
    }
}
