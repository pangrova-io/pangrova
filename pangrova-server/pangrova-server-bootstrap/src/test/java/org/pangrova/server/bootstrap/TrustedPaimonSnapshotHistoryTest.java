package org.pangrova.server.bootstrap;

import java.util.Set;
import org.junit.jupiter.api.Test;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrustedPaimonSnapshotHistoryTest {
    @Test
    void roleCannotReuseOrdinaryPaimonOrOtherStorageProof() {
        var release = new TrustedReleaseEvidence.Release("a".repeat(40), "snapshot-fixture",
                "linux-x86_64", "2", "1");
        var hash = "b".repeat(64);
        var artifacts = new TrustedReleaseEvidence.Artifacts(hash, hash, hash, hash);
        var role = TrustedReleaseRole.PAIMON_SNAPSHOT_HISTORY;
        var acceptedCohort = "PAIMON211:S3:ACCEPTED_HISTORY_V2:" + hash;
        var accepted = new TrustedReleaseEvidence.Acceptance(role, release, artifacts,
                "fixture-copy", hash, Set.of(acceptedCohort));
        assertThat(accepted.cohorts()).containsExactly(acceptedCohort);
        var read = "PAIMON211:S3:LOOKUP_MOR_READ_V1:" + hash;
        assertThat(new TrustedReleaseEvidence.Acceptance(role, release, artifacts, "fixture-copy", hash,
                Set.of(read)).cohorts()).containsExactly(read).doesNotContain(acceptedCohort);
        for (String other : Set.of("PAIMON_S3", "PAIMON211:S3:ACCEPTED_HISTORY_V1:" + hash,
                "PAIMON211:S3:ACCEPTED_HISTORY_V2:" + "B".repeat(64),
                "PAIMON211:S3:ACCEPTED_HISTORY_V2:" + hash.substring(1),
                "PAIMON211:OSS:ACCEPTED_HISTORY_V2:" + hash,
                "PAIMON211:OSS:LOOKUP_MOR_READ_V1:" + hash, "PAIMON211:S3:LOOKUP_MOR_V1:" + hash,
                "PAIMON211:S3:LOOKUP_MOR_READ_V1:" + hash.substring(1),
                "PAIMON211:OSS:FIXED_PK_LOGICAL_V1:" + hash)) {
            assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(role, release,
                    artifacts, "fixture-copy", hash, Set.of(other)))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("snapshot history cohorts");
        }
    }
}
