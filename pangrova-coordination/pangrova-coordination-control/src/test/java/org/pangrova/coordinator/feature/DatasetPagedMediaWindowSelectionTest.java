package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.access.StageObjectRetention.Window;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetPagedMediaWindowSelectionTest {
    @Test
    void originalTailMemberSupportsSameExactBoundedBatchAndRejectsSubstitution() {
        var object = new ExactObjectRevision(StorageType.S3, "a".repeat(64), "stage/media.bin", "v1", 100);
        var horizon = Instant.parse("2031-01-01T00:00:00Z");
        var declared = new DatasetExternalMediaManifest.DeclaredMember("sample-000256", UUID.randomUUID(), horizon,
                "stage", UUID.randomUUID(), 3, "media.bin", object, "b".repeat(64), 64, 36);
        var retained = declared.prove(object, declared.objectSha256(), horizon);
        var located = new DatasetExternalMediaBatchSelection.Located(declared, retained, horizon, true);
        var requests = List.of(new DatasetExternalMediaWindowBatch.SelectedRequest(declared.memberId(),
                new DatasetExternalMediaWindowBatch.Request("last", new Window(99, 1))));
        var result = DatasetExternalMediaBatchSelection.resolveLocated(requests, ignored -> located);
        assertThat(result).hasSize(1);
        assertThat(result.get(0).retained()).isEqualTo(retained);
        assertThat(result.get(0).managed()).isTrue();
        assertThatThrownBy(() -> DatasetExternalMediaBatchSelection.resolveLocated(
                List.of(new DatasetExternalMediaWindowBatch.SelectedRequest("foreign",
                    new DatasetExternalMediaWindowBatch.Request("bad", new Window(99, 1)))), ignored -> located))
                .hasMessageContaining("not in this Dataset version");
        assertThatThrownBy(() -> DatasetExternalMediaBatchSelection.resolveLocated(
                List.of(new DatasetExternalMediaWindowBatch.SelectedRequest(declared.memberId(),
                    new DatasetExternalMediaWindowBatch.Request("outside", new Window(63, 1)))), ignored -> located))
                .hasMessageContaining("admitted member");
    }
}
