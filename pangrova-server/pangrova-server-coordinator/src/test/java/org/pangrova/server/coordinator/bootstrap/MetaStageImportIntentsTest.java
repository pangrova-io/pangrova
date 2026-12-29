package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.enums.StageSourceSelectionMode;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Destination;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Submission;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class MetaStageImportIntentsTest {
    private static UUID id(int n) {
        long value = 0x0101010101010101L * n;
        return new UUID(value, value);
    }

    static Submission original() {
        var target = new StageImportRows.Target("c", "s", "t", "blob");
        var destination = new Destination(id(4).toString(), target, "physical", "catalog-instance", 8, 0);
        var selection = new StageSourceSelection(StageSourceSelectionMode.EXPECTED_EXACT,
                List.of(new StageSourceSelection.Source("p/a", "v1", 9L)));
        return new Submission(id(1), "tenant", "alice", id(2), Instant.ofEpochSecond(5, 123000),
                "profile", id(3), 7, destination, "05".repeat(32), StagePublicationMode.GOVERNED_CONTENT, selection);
    }

    @Test
    void immutableV1SubmissionMatchesTheStateMachineVector() {
        var o = original();
        var bytes = MetaStageImportSubmission.encode(o);
        assertThat(HexFormat.of().formatHex(Sha256Digests.sha256().digest(bytes.toByteArray())))
                .isEqualTo("08491e8f0e91cac5179d0d578cca8d7c4df0b34ec0387bba8a0b71d3e9eff834");
        assertThat(MetaStageImportSubmission.decode(bytes)).isEqualTo(o);
        var discover = o.withSelection(StageSourceSelection.discoverCurrent(List.of("b", "a")));
        assertThat(MetaStageImportSubmission.decode(MetaStageImportSubmission.encode(discover))).isEqualTo(discover);
        assertThatThrownBy(() -> MetaStageImportSubmission.decode(bytes.substring(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MetaStageImportSubmission.decode(bytes.concat(ByteString.copyFromUtf8("x"))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsOversizedSelectionWithoutTruncatingIt() {
        var paths = java.util.stream.IntStream.range(0, 1000).mapToObj(i -> "p".repeat(60) + i).toList();
        var o = original().withSelection(StageSourceSelection.discoverCurrent(paths));
        assertThatThrownBy(() -> MetaStageImportSubmission.encode(o)).isInstanceOf(IllegalArgumentException.class);
    }
}
