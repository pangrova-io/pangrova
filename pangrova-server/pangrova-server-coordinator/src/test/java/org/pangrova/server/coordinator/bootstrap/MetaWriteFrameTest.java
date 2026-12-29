package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.QueryJournalIntentCodec.WriteFields;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;

import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaWriteFrameTest {
    @Test
    void exactFrameReinstatesEveryFragmentBindingAndAuthority() throws IOException {
        var entry = original();
        var event = event(entry, 3);
        byte[] bytes = MetaWriteFrame.redo(event, entry);
        var recovered = MetaWriteFrame.readRedo(event, bytes);
        assertThat(recovered).usingRecursiveComparison().isEqualTo(entry);
        assertThat(MetaWriteFrame.redo(event, recovered)).containsExactly(bytes);
    }

    @Test
    void replacementGrantAlteredFragmentAndTruncationAreNotOriginals() {
        var entry = original();
        var event = event(entry, 3);
        byte[] bytes = MetaWriteFrame.redo(event, entry);
        assertThatThrownBy(() -> MetaWriteFrame.readRedo(event(entry, 4), bytes))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> MetaWriteFrame.readRedo(event, Arrays.copyOf(bytes, bytes.length - 1)))
                .isInstanceOf(IOException.class);
        bytes[bytes.length - 1] ^= 1;
        assertThatThrownBy(() -> MetaWriteFrame.readRedo(event, bytes))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("commitFingerprint");
    }

    @Test
    void onlyTheSameGrantCanExtendTheAuthenticatedWritersDeadline() {
        var acquired = Instant.ofEpochSecond(1);
        var deadline = Instant.ofEpochSecond(200);
        var admitted = new ExecutionAnchor("run", "coordinator", "process", 3, acquired, deadline);
        assertThat(MetaWriteQualityGate.currentGrant(admitted, admitted)).isTrue();
        assertThat(MetaWriteQualityGate.currentGrant(admitted,
                new ExecutionAnchor("run", "coordinator", "process", 3, acquired, deadline.plusSeconds(1)))).isTrue();
        assertThat(MetaWriteQualityGate.currentGrant(admitted,
                new ExecutionAnchor("run", "coordinator", "process", 3, acquired, deadline.minusSeconds(1)))).isFalse();
        assertThat(MetaWriteQualityGate.currentGrant(admitted,
                new ExecutionAnchor("run", "coordinator", "another", 3, acquired, deadline))).isFalse();
        assertThat(MetaWriteQualityGate.currentGrant(admitted,
                new ExecutionAnchor("run", "coordinator", "process", 3, acquired.plusNanos(1), deadline))).isFalse();
        assertThat(MetaWriteQualityGate.currentGrant(admitted,
                new ExecutionAnchor("run", "coordinator", "process", 4, acquired, deadline))).isFalse();
    }

    private static WriteFields event(WriteCommitEntry entry, int fence) {
        var anchor = new ExecutionAnchor("run", "coordinator", "process", fence,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200));
        return new WriteFields(new DdlOwner(anchor, "03".repeat(32), 1), new UUID(1, 1), "04".repeat(32),
                entry.commitFingerprint(), Optional.empty());
    }

    private static WriteCommitEntry original() {
        byte[] binding = {2};
        var receipt = new WriteAuthorizationReceipt(new byte[]{1}, new WriteDeclarationSnapshot(
                new QualifiedTableName("lake", "sales", "orders"), "01".repeat(32), "02".repeat(32), false));
        var fragments = List.of(new byte[]{3}, new byte[]{4, 5});
        var key = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent("run", "tenant-a", "lake",
                "sales.orders", "APPEND", 10L, binding, "alice", receipt, null), fragments);
        return new WriteCommitEntry("run", "lake", "sales.orders", WriteCommitState.PENDING, 1L,
                fragments, "APPEND", key, "tenant-a", "alice", receipt, 10L, binding, key,
                "coordinator", "process", 3L, null, null, null);
    }
}
