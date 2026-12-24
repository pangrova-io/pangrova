package org.pangrova.common.client.stage;

import org.junit.jupiter.api.Test;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.common.json.JsonMapperFactory;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageImportRequestTest {
    @Test
    void bothModesUseOneCanonicalRequest() throws Exception {
        var json = JsonMapperFactory.create();
        UUID importId = UUID.randomUUID();
        UUID stageId = UUID.randomUUID();
        UUID destinationId = UUID.randomUUID();
        for (var selection : List.of(
                StageSourceSelection.discoverCurrent(List.of("z.pdf", "a.jpg")),
                StageSourceSelection.expectedExact(List.of(new StageSourceSelection.Source("a.jpg", "opaque-id", 4L))))) {
            var request = new StageImportRequest(importId, stageId, destinationId, selection);
            var wire = json.valueToTree(request);
            assertThat(wire.size()).isEqualTo(4);
            assertThat(wire.path("selection").path("mode").textValue()).isEqualTo(selection.mode().name());
            assertThat(wire.has("paths")).isFalse();
            assertThat(wire.has("expectedSources")).isFalse();
            assertThat(json.readValue(json.writeValueAsBytes(request), StageImportRequest.class)).isEqualTo(request);
            assertThat(json.readValue(CanonicalJsonMapper.writeValueAsStringUnchecked(request),
                    StageImportRequest.class)).isEqualTo(request);
        }
    }

    @Test
    void exactReplayCannotSubstituteAnotherVersionAtTheSamePathAndLength() throws Exception {
        var json = JsonMapperFactory.create();
        var oldSelection = StageSourceSelection.expectedExact(
                List.of(new StageSourceSelection.Source("a.jpg", "original-version", 5L)));
        var newSelection = StageSourceSelection.expectedExact(
                List.of(new StageSourceSelection.Source("a.jpg", "successor-version", 5L)));
        var request = new StageImportRequest(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), oldSelection);
        var successor = new StageImportRequest(request.importId(), request.stageId(), request.destinationTableId(),
                newSelection);
        var reopened = json.readValue(json.writeValueAsBytes(request), StageImportRequest.class);
        var reopenedSuccessor = json.readValue(json.writeValueAsBytes(successor), StageImportRequest.class);
        assertThat(reopened).isEqualTo(request);
        assertThat(reopenedSuccessor).isEqualTo(successor);
        assertThat(reopened.selection()).isNotEqualTo(reopenedSuccessor.selection());
    }

    @Test
    void canonicalRequestDigestPreservesUnicodeExactLongAndScope() {
        UUID importId = UUID.fromString("11111111-1111-1111-1111-111111111111");
        UUID stageId = UUID.fromString("22222222-2222-2222-2222-222222222222");
        UUID destination = UUID.fromString("33333333-3333-3333-3333-333333333333");
        var exact = StageSourceSelection.expectedExact(List.of(
                new StageSourceSelection.Source("\uE000.txt", "ver-private", 0L),
                new StageSourceSelection.Source("\uD83D\uDE00.jpg", "ver-emoji", 9007199254740993L)));
        var request = new StageImportRequest(importId, stageId, destination, exact);
        assertThat(request.requestSha256())
                .isEqualTo("b3cfa6e34fbc20f931565b6aeebc9810c907a5429c9a92885544b43ac607bd90");
        assertThat(new StageImportRequest(importId, stageId, destination,
                StageSourceSelection.discoverCurrent(List.of("z", "a"))).requestSha256())
                .isEqualTo("5d5164fab7c1840afe13b14fcd6e3a17be28bd88d1890190af5d20f91fe76c59");
        assertThat(new StageImportRequest(importId, UUID.randomUUID(), destination, exact).requestSha256())
                .isNotEqualTo(request.requestSha256());
        assertThat(new StageImportRequest(importId, stageId, UUID.randomUUID(), exact).requestSha256())
                .isNotEqualTo(request.requestSha256());
        assertThat(new StageImportRequest(importId, stageId, destination,
                StageSourceSelection.expectedExact(List.of(
                        new StageSourceSelection.Source("\uE000.txt", "other-version", 0L),
                        new StageSourceSelection.Source("\uD83D\uDE00.jpg", "ver-emoji", 9007199254740993L))))
                .requestSha256()).isNotEqualTo(request.requestSha256());
    }

    @Test
    void rejectsNonCanonicalRequestsBeforeSubmission() {
        var json = JsonMapperFactory.create();
        var request = new StageImportRequest(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                StageSourceSelection.discoverCurrent(List.of("a.jpg")));
        var wire = json.valueToTree(request);
        for (String field : List.of("importId", "stageId", "destinationTableId", "selection")) {
            var missing = ((com.fasterxml.jackson.databind.node.ObjectNode) wire).deepCopy();
            missing.remove(field);
            assertThatThrownBy(() -> json.treeToValue(missing, StageImportRequest.class))
                    .isInstanceOf(com.fasterxml.jackson.core.JsonProcessingException.class);
        }
        var invalid = ((com.fasterxml.jackson.databind.node.ObjectNode) wire).deepCopy();
        invalid.put("stageId", "1-1-1-1-1");
        assertThatThrownBy(() -> json.treeToValue(invalid, StageImportRequest.class))
                .isInstanceOf(com.fasterxml.jackson.core.JsonProcessingException.class);
        var legacy = ((com.fasterxml.jackson.databind.node.ObjectNode) wire).deepCopy();
        legacy.putArray("paths").add("a.jpg");
        assertThatThrownBy(() -> json.treeToValue(legacy, StageImportRequest.class))
                .isInstanceOf(com.fasterxml.jackson.core.JsonProcessingException.class);
    }
}
