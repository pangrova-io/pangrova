package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.GenerationClient.Access;
import org.pangrova.metastore.client.GenerationClient.Page;
import org.pangrova.metastore.client.GenerationClient.Submission;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GenerationClientTest {
    private static final Page PAGE = new Page("page", 1, 2, 3, 5, ByteString.copyFromUtf8("page"));

    private static Submission input(List<Page> pages) {
        return new Submission("tenant", "alice", "job", "artifact", "v1", "TABULAR_EXPORT", "EXPORT",
                "dedup", "01".repeat(32), 100, 8192, List.of(
                        new Access("catalog", "schema", "source", "SELECT"),
                        new Access("catalog", "schema", "target", "ALTER")),
                ByteString.copyFromUtf8("job"), ByteString.copyFromUtf8("dispatch"), pages);
    }

    @Test
    void canonicalInputMatchesRustAndRequiresEveryByte() {
        var expected = input(List.of(PAGE));
        var bytes = expected.canonical();
        assertThat(Sha256Digests.sha256Hex(bytes))
                .isEqualTo("90b691055d55b94fe5b3fb4b25ada6681824dd08848403433009aac8865aec4a");
        assertThat(Submission.decode(bytes)).isEqualTo(expected);
        assertThatThrownBy(() -> Submission.decode(Arrays.copyOf(bytes, bytes.length - 1)))
                .isInstanceOf(StatusRuntimeException.class);
        assertThatThrownBy(() -> Submission.decode(Arrays.copyOf(bytes, bytes.length + 1)))
                .isInstanceOf(StatusRuntimeException.class);
    }

    @Test
    void rejectsDuplicatePageCoordinatesAndMismatchedQueueEvidence() {
        var duplicate = new Page("second", 1, 2, 3, 5, ByteString.copyFromUtf8("other"));
        assertThatThrownBy(() -> input(List.of(PAGE, duplicate))).isInstanceOf(StatusRuntimeException.class);
        var candidate = new GenerationClient.Candidate(new GenerationClient.Position("tenant", "job", 100),
                ByteString.copyFrom(Sha256Digests.sha256().digest(input(List.of(PAGE)).canonical())), 8192);
        candidate.requireMatches(input(List.of(PAGE)));
        var altered = new Page("page", 1, 2, 3, 5, ByteString.copyFromUtf8("altered"));
        assertThatThrownBy(() -> candidate.requireMatches(input(List.of(altered))))
                .isInstanceOf(StatusRuntimeException.class);
        assertThatThrownBy(() -> input(List.of())).isInstanceOf(StatusRuntimeException.class);
    }
}
