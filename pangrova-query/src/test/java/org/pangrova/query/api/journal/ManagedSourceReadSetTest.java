package org.pangrova.query.api.journal;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ManagedSourceReadSetTest {
    private static final String ATTEMPT = "a".repeat(64);

    @Test
    void membershipSequenceIsBoundedCanonicalAndImmutable() {
        var second = membership("c");
        var first = membership("b");
        var input = new ArrayList<>(List.of(second, first));
        var readSet = new ManagedSourceReadSet(ATTEMPT, input);
        input.clear();
        assertThat(readSet.memberships()).containsExactly(first, second);
        assertThatThrownBy(() -> readSet.memberships().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> new ManagedSourceReadSet(ATTEMPT, List.of(first, first)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ManagedSourceReadSet(ATTEMPT, Collections.nCopies(4097, first)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void taskJournalPreservesQualifiedOssScopeAndRejectsChangedDeployments() {
        var source = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(
                new org.pangrova.connector.api.metadata.SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 1, "oss://bucket/dataset", 2,
                "_pangrova/prepared/" + ATTEMPT + ".manifest", new byte[32], new byte[32], 64, "V2",
                ATTEMPT, 3, "b".repeat(64));
        var pinned = ManagedSourceReadSet.Membership.from(source);
        assertThat(pinned.exactRevisionScopeSha256()).isEqualTo(source.exactRevisionScopeSha256());
        assertThatThrownBy(() -> new ManagedSourceReadSet.Membership(pinned.catalog(), pinned.incarnation(),
                4, pinned.tenant(), pinned.tableId(), pinned.generation(), pinned.datasetUri(), pinned.version(),
                pinned.fingerprint(), pinned.originRevision(), pinned.manifestPath(), pinned.manifestSha256(),
                pinned.schemaSha256(), pinned.manifestSize(), pinned.namingScheme(), pinned.exactRevisionScopeSha256()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("OSS source identity");
    }

    private static ManagedSourceReadSet.Membership membership(String fingerprint) {
        return new ManagedSourceReadSet.Membership("lake", "incarnation", 1, "tenant", "table", 1,
                "/data", 1, fingerprint.repeat(64), 1, "manifest", "d".repeat(64), "e".repeat(64),
                100, "V2");
    }
}
