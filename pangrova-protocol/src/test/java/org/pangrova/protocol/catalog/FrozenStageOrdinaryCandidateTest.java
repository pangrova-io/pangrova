package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.FrozenStageWriteProjection;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Validates the original joined wire only, without claiming that a physical SDK write occurred. */
final class FrozenStageOrdinaryCandidateTest {
    private static final byte[] TRANSACTION = {1};
    private static final byte[] MANIFEST = {2};
    private static final ByteString OBSERVED = ByteString.copyFrom(new byte[32]);

    @Test
    void originalFrozenStageRequiresAnObservedProjectionAndOrdinaryCannotUseOne() {
        var stage = request(OBSERVED);
        var ordinary = LanceOrdinaryPreparationRequest.from(PrepareDistributedWriteRequest.getDefaultInstance());
        var matched = candidate(OBSERVED);
        var legacy = candidate(ByteString.EMPTY);
        byte[] wrong = new byte[32];
        wrong[0] = 1;
        stage.requireObservedProjection(matched);
        ordinary.requireObservedProjection(legacy);
        assertThatThrownBy(() -> stage.requireObservedProjection(legacy)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> stage.requireObservedProjection(candidate(ByteString.copyFrom(wrong))))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> ordinary.requireObservedProjection(matched)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> candidate(ByteString.copyFrom(new byte[31])))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void recoveryKeepsTheOriginalJoinedDigestOnlyWithTheSameObservedProjection() {
        var original = candidate(OBSERVED);
        var recovered = candidate(original.observedStageProjection());
        assertThat(recovered.joinedSha256()).containsExactly(original.joinedSha256());
        assertThat(candidate(ByteString.EMPTY).joinedSha256()).isNotEqualTo(original.joinedSha256());
    }

    @Test
    void finalPreparationCannotReplaceTheOriginalRegisteredWorkerInventory() {
        var original = CapabilityInventory.newBuilder().setNativeEngineVersion("original-native").build();
        var changed = original.toBuilder().setNativeEngineVersion("other").build();
        var preparation = new LanceOrdinaryFileAuthority.FrozenStagePreparation(
                FrozenStageWriteProjection.getDefaultInstance(), "worker",
                new WorkerExecutionIdentity(java.util.UUID.randomUUID().toString(),
                        java.util.UUID.randomUUID().toString()),
                Sha256Digests.sha256Hex(original.toByteArray()));
        assertThat(preparation.matchesInventory(original)).isTrue();
        assertThat(preparation.matchesInventory(changed)).isFalse();
        assertThat(preparation.matchesInventory(null)).isFalse();
    }

    private static LanceOrdinaryFinalObjects.Candidate candidate(ByteString observed) {
        return LanceOrdinaryFinalObjects.Candidate.from(
                OrdinaryPublicationWire.encodeCandidate(TRANSACTION, MANIFEST, 1, observed));
    }

    private static LanceOrdinaryPreparationRequest request(ByteString expected) {
        return LanceOrdinaryPreparationRequest.from(PrepareDistributedWriteRequest.newBuilder()
                .setFrozenStageProjection(FrozenStageWriteProjection.newBuilder().setFileColumn("file_value")
                        .setPhysicalProjectionSha256(expected).setRows(1)).build());
    }
}
