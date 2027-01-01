package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.TrainingDatasetReleaseAction;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceReleaseClaim;
import org.pangrova.metastore.client.TrainingDatasetClient;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaDatasetLanceHoldTest {
    private static final Key KEY = new Key(new TrainingDatasetId("tenant", "lake", "ml", "training"), 1);

    private static DatasetSourceHold member(String name) {
        var source = new Source("lake.raw." + name, "7", "LANCE", name, "s3://bucket/" + name + ".lance", "aa".repeat(32));
        return new DatasetSourceHold(source, "aa".repeat(32), "lance-v1:" + "ab".repeat(32) + ":" + "cd".repeat(32),
                "owner-" + name);
    }

    private static TrainingDatasetClient.Hold intended(DatasetSourceHold member) {
        return MetaTrainingDatasets.Document.originalHold(member).at(TrainingDatasetClient.Phase.INTENDED);
    }

    @Test
    void everyOrdinaryS3ExportMemberRequiresItsOwnAtomicPin() {
        var first = member("first");
        var second = member("second");
        var members = List.of(first, second);
        var left = intended(first).pinOrdinaryLance();
        var right = intended(second).pinOrdinaryLance();
        MetaDatasetLifecycle.requireExportPins(members, List.of(left, right));
        assertThatThrownBy(() -> MetaDatasetLifecycle.requireExportPins(members, List.of(right, left)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> MetaDatasetLifecycle.requireExportPins(members, List.of(left)))
                .isInstanceOf(IllegalStateException.class);
        for (var phase : TrainingDatasetClient.Phase.values()) {
            // Even an external ACK for the exact same immutable declaration cannot supply a reverse hold.
            var external = intended(second).at(phase);
            assertThatThrownBy(() -> MetaDatasetLifecycle.requireExportPins(members, List.of(left, external)))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void onlyTheClosedOriginalIntentProvesNoExternalPermitWasIssued() {
        var planned = member("planned");
        var issued = member("issued");
        var members = List.of(planned, issued);
        var holds = List.of(intended(planned), intended(issued).at(TrainingDatasetClient.Phase.ENTERED));
        var ledger = new DatasetLedger();
        for (var member : members) {
            ledger.claims.put(member.owner(), new SourceReleaseClaim(KEY, member, UUID.randomUUID(),
                    TrainingDatasetReleaseAction.REVOKE_UNCERTAIN, Instant.EPOCH));
        }
        assertThatThrownBy(() -> MetaDatasetLifecycle.completeLocalClaims(KEY, holds, members, ledger))
                .isInstanceOf(RuntimeException.class);
        assertThat(ledger.released).isEmpty();
        ledger.phase = DatasetLedger.Phase.RELEASING;
        assertThat(MetaDatasetLifecycle.completeLocalClaims(KEY, holds, members, ledger)).isTrue();
        assertThat(ledger.released).containsExactly(planned.owner());
        assertThat(MetaDatasetLifecycle.completeLocalClaims(KEY, holds, members, ledger)).isFalse();
    }

    @Test
    void onlyExactCoLocatedMembersCanSkipExternalUnpin() {
        var first = member("first");
        var second = member("second");
        var external = member("external");
        var unknown = member("unknown");
        var members = List.of(first, second, external, unknown);
        var originals = List.of(intended(first).pinOrdinaryLance(), intended(second).pinOrdinaryLance(),
                intended(external).at(TrainingDatasetClient.Phase.PINNED),
                intended(unknown).at(TrainingDatasetClient.Phase.ENTERED));
        var ledger = new DatasetLedger();
        ledger.phase = DatasetLedger.Phase.RELEASING;
        for (var member : members) {
            ledger.claims.put(member.owner(), new SourceReleaseClaim(KEY, member, UUID.randomUUID(),
                    member.equals(unknown) ? TrainingDatasetReleaseAction.REVOKE_UNCERTAIN
                            : TrainingDatasetReleaseAction.UNPIN_CONFIRMED, Instant.EPOCH));
        }
        assertThat(MetaDatasetLifecycle.completeLocalClaims(KEY, originals, members, ledger)).isTrue();
        assertThat(ledger.released).containsExactly(first.owner(), second.owner());
        assertThat(MetaDatasetLifecycle.completeLocalClaims(KEY, originals, members, ledger)).isFalse();
        assertThatThrownBy(() -> MetaDatasetLifecycle.completeLocalClaims(KEY, originals,
                List.of(second, first, external, unknown), ledger)).isInstanceOf(IllegalStateException.class);
        ledger.claims.put(second.owner(), new SourceReleaseClaim(KEY, second, UUID.randomUUID(),
                TrainingDatasetReleaseAction.REVOKE_UNCERTAIN, Instant.EPOCH));
        assertThatThrownBy(() -> MetaDatasetLifecycle.completeLocalClaims(KEY, originals, members, ledger))
                .isInstanceOf(IllegalStateException.class);
    }
}
