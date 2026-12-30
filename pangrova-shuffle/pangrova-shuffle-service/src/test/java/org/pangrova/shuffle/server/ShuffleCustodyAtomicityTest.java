package org.pangrova.shuffle.server;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

@Tag("integration")
class ShuffleCustodyAtomicityTest {
    @Test
    void successfulWorkCommitsAndReopensAtTheExactGeneration(@TempDir Path work) throws Exception {
        try (var deployment = new ShuffleOwnerFixture(work)) {
            var owner = deployment.acquire("atomic-shuffle");
            var original = ShuffleOwnerFixture.registration("atomic-shuffle", "first", owner, 1);
            try (var store = deployment.connect()) {
                var result = store.register(original);
                assertThat(result.identity().shuffleId()).isEqualTo("first");
                assertThat(store.activeIds("atomic-shuffle")).containsExactly("first");
                assertThatThrownBy(() -> store.register(ShuffleOwnerFixture.registration(
                        "atomic-shuffle", "other", owner, 1))).isInstanceOf(IllegalStateException.class);
                assertThat(store.findAllocation("other")).isEmpty();
            }
            try (var reopened = deployment.connect()) {
                assertThat(reopened.activeIds("atomic-shuffle")).containsExactly("first");
                var result = reopened.findAllocation("first").orElseThrow();
                assertThat(result.owner()).isEqualTo(owner);
                assertThat(result.identity().planEpoch()).isOne();
            }
        }
    }

    @Test
    void failedMutationNeverPublishesStagedPages(@TempDir Path work) throws Exception {
        try (var deployment = new ShuffleOwnerFixture(work); var store = deployment.connect()) {
            var owner = deployment.acquire("atomic-pages");
            store.register(ShuffleOwnerFixture.registration("atomic-pages", "one", owner, 1));
            var stale = store.scope("atomic-pages");
            stale.items.get("one").inventory = new byte[9000];
            var winning = store.scope("atomic-pages");
            winning.items.get("one").version = 2;
            winning.publish(store.client, 1, owner, Long.MAX_VALUE);
            var revision = store.scope("atomic-pages").scope.getRevision();
            assertThatThrownBy(() -> stale.publish(store.client, 1, owner, Long.MAX_VALUE))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("conflict");
            var selected = store.read("one");
            assertThat(selected.revision()).isEqualTo(revision);
            assertThat(selected.batches()).isEmpty();
            assertThat(selected.allocation().metadataVersion()).isEqualTo(2);
        }
    }

    @Test
    void failedEncodingDoesNotMaskTheCauseOrSendPartialWork() {
        var failure = new IOException("record failed");
        assertThatThrownBy(() -> MetaShuffleClient.bytes(out -> {
            out.writeLong(1);
            throw failure;
        })).isInstanceOf(IllegalArgumentException.class).hasCause(failure);
        var unchecked = new IllegalStateException("failed after output");
        assertThat(catchThrowable(() -> MetaShuffleClient.bytes(out -> {
            out.writeLong(2);
            throw unchecked;
        }))).isSameAs(unchecked);
        var error = new AssertionError("aborted");
        assertThat(catchThrowable(() -> MetaShuffleClient.bytes(out -> {
            out.writeLong(3);
            throw error;
        }))).isSameAs(error);
    }
}
