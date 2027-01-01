package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetSnapshotRequestTest {
    @Test
    void namesVersionManifestAndEndpointAreNotInterchangeable() {
        String manifest = "31".repeat(32);
        String digest = DatasetSnapshotRequest.fingerprint("tenant", "cat", "schema", "dataset", 3, manifest);
        assertThat(digest).isEqualTo("cef0688a32b284c12e8ec6a464455198259d307dc87b6b36e9d837369843f8a2");
        assertThat(DatasetSnapshotRequest.fingerprint("tenant", "cat", "schema", "dataset", 4, manifest)).isNotEqualTo(digest);
        assertThat(DatasetSnapshotRequest.fingerprint("tenant", "cat", "schema", "dataset", 3, "32".repeat(32))).isNotEqualTo(digest);
        assertThat(DatasetSnapshotRequest.fingerprint("tenant2", "cat", "schema", "dataset", 3, manifest)).isNotEqualTo(digest);
        assertThat(DatasetSnapshotRequest.fingerprint("tenant", "cats", "chema", "dataset", 3, manifest)).isNotEqualTo(digest);
        assertThatThrownBy(() -> DatasetSnapshotRequest.fingerprint("tenant", "*", "schema", "dataset", 3, manifest))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DatasetSnapshotRequest.fingerprint("tenant", "cat", "schema", "dataset", 3, "00".repeat(32)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
