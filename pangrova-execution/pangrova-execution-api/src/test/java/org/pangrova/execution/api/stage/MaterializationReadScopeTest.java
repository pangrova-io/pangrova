package org.pangrova.execution.api.stage;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.stage.MaterializationReadScope.AppendMember;
import org.pangrova.execution.api.stage.MaterializationReadScope.SnapshotMember;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationReadScopeTest {
    private static final String DIGEST = "a".repeat(64);
    private static final SnapshotMember BASE = new SnapshotMember("lake.hidden.base", 12, "base-identity", DIGEST);
    private static final SnapshotMember TARGET = new SnapshotMember("lake.raw.events", 13, "target-identity", DIGEST);

    @Test
    void snapshotAndAppendHaveDistinctFrozenTranscripts() {
        var previous = new MaterializationReadScope(DIGEST, List.of(TARGET, BASE));
        var append = new AppendMember(TARGET, 99, "before-identity"); // opaque snapshots are not counters
        var current = new MaterializationReadScope(DIGEST, List.of(append, BASE));
        assertThat(Sha256Digests.sha256Hex(previous.canonicalScope())).isEqualTo("a441eb5dc5565c39bd901c56e75bb8667d8e59229f13f74c45fb420c7b989b6d");
        assertThat(Sha256Digests.sha256Hex(current.canonicalScope())).isEqualTo("dfdcff13177d2cea267ef168a636d762aa3bce7a87394fbd9fbeeb6bd9c8fa6f");
        assertThat(current.canonicalScope()).isEqualTo(
                new MaterializationReadScope(DIGEST, List.of(BASE, append)).canonicalScope());
        assertThat(current.canonicalScope()).isNotEqualTo(previous.canonicalScope());
        assertThat(current.requireSource(TARGET.name())).isEqualTo(append);
        assertThat(current.requireSource(BASE.name())).isEqualTo(BASE);
        assertThatThrownBy(() -> current.requireSource("lake.raw.other"))
                .hasMessageContaining("Unexpected");
    }

    @Test
    void typedAppendRequiresOneRangeAndOneDistinctBase() {
        var append = new AppendMember(TARGET, 99, "before-identity");
        assertThatThrownBy(() -> new AppendMember(TARGET, TARGET.snapshot(), "before-identity"))
                .hasMessageContaining("interval");
        assertThatThrownBy(() -> new MaterializationReadScope(DIGEST, List.of(append)))
                .hasMessageContaining("one exact range");
        assertThatThrownBy(() -> new MaterializationReadScope(DIGEST, List.of(append,
                new AppendMember(BASE, 20, "previous-base")))).hasMessageContaining("one exact range");
        assertThatThrownBy(() -> new MaterializationReadScope(DIGEST, List.of(append, TARGET)))
                .hasMessageContaining("Duplicate");
        var sources = new ArrayList<MaterializationReadScope.Member>(List.of(append, BASE));
        var scope = new MaterializationReadScope(DIGEST, sources);
        sources.clear();
        assertThat(scope.sources()).containsExactly(BASE, append);
        assertThatThrownBy(() -> scope.sources().clear()).isInstanceOf(UnsupportedOperationException.class);
    }
}
