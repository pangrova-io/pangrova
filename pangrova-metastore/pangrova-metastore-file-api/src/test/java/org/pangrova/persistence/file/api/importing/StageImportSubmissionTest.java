package org.pangrova.persistence.file.api.importing;

import org.pangrova.common.enums.StagePublicationMode;

import org.junit.jupiter.api.Test;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.file.api.importing.StageImportRows;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageImportSubmissionTest {
    @Test
    void canonicalPathsRemainIndependentOfCallerAndCannotBeChangedAfterAdmission() {
        var paths = new ArrayList<>(List.of("b.jpg", "a.jpg"));
        var target = new StageImportJobStore.Destination("table-id",
                new StageImportRows.Target("catalog", "schema", "table", "file"), "physical", "catalog-id", 1, 0);
        var intent = new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", UUID.randomUUID(),
                Instant.EPOCH, "profile", UUID.randomUUID(), 1, target, "a".repeat(64), StagePublicationMode.GOVERNED_CONTENT,
                        StageSourceSelection.discoverCurrent(paths));
        assertThat(paths).containsExactly("b.jpg", "a.jpg");
        paths.clear();
        assertThat(intent.relativePaths()).containsExactly("a.jpg", "b.jpg");
        assertThatThrownBy(() -> intent.relativePaths().clear()).isInstanceOf(UnsupportedOperationException.class);
    }
}
