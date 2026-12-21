package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcPaimonOriginalLookupRecoveryTest {
    private static final UUID REVISION = new UUID(0, 1);
    private static final long SNAPSHOT = 7;

    @Test
    void classifiesOnlyTheOriginalSettledLookupCohort() {
        var reference = reference();
        var lookup = group(0, reference.wire());
        assertThat(JdbcPaimonCompactionAuthority.recordedLookupMor(page(lookup), SNAPSHOT, REVISION)).isTrue();
        var ordinary = group(0, "original-paimon-group");
        assertThat(JdbcPaimonCompactionAuthority.recordedLookupMor(page(ordinary), SNAPSHOT, REVISION)).isFalse();
    }

    @Test
    void rejectsMixedMalformedAndDifferentOriginalPublication() {
        var lookup = group(0, reference().wire());
        assertThatThrownBy(() -> JdbcPaimonCompactionAuthority.recordedLookupMor(
                page(lookup, group(1, "original-paimon-group")), SNAPSHOT, REVISION))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("combines independent");
        assertThatThrownBy(() -> JdbcPaimonCompactionAuthority.recordedLookupMor(
                page(group(0, reference().wire() + ":damaged")), SNAPSHOT, REVISION))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("reference shape");
        assertThatThrownBy(() -> JdbcPaimonCompactionAuthority.recordedLookupMor(page(lookup), SNAPSHOT + 1, REVISION))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("retained source snapshot");
        assertThatThrownBy(() -> JdbcPaimonCompactionAuthority.recordedLookupMor(
                page(lookup), SNAPSHOT, new UUID(0, 3)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("retained source snapshot");
    }

    private static PaimonLookupMorCompactionReference reference() {
        return new PaimonLookupMorCompactionReference(SNAPSHOT, REVISION, 0, 3, 4, 901,
                "a".repeat(64), "b".repeat(64));
    }

    private static CompactionPlan.Group group(int ordinal, String wire) {
        return new CompactionPlan.Group(ordinal,
                new CompactionPlan.Scope("c".repeat(64), "d".repeat(64), OptionalInt.of(0)),
                Sha256Digests.sha256Hex(wire), wire, 3, 901, 901);
    }

    private static CompactionPlanPage page(CompactionPlan.Group... groups) {
        var table = new UUID(0, 2);
        var version = new TableVersionToken("PAIMON", Long.toString(SNAPSHOT));
        var run = new ConnectorMaintenanceRun(table, new UUID(0, 4), "worker-owner", 1, version.token());
        var identity = new TableIdentity("PAIMON", table.toString(), "s3://bucket/warehouse/table", "schema");
        var plan = new CompactionPlan(run, identity, version, "e".repeat(64),
                new CompactionPlan.Budget(4, 8192, 4, 4096, 4096, 4, 4096));
        return new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan), List.of(groups), Optional.empty());
    }
}
