package org.pangrova.coordinator.streaming;

import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Holds an unsupported SDK receipt as an unresolved original checkpoint; never publishes a rewritten fragment. */
final class PaimonCdcSerializerFixture {
    private PaimonCdcSerializerFixture() {}

    static List<byte[]> priorEmptyFragments(List<byte[]> currentMarkers, int unsupportedVersion) throws IOException {
        assertThat(currentMarkers).hasSize(1);
        // The current SDK supplied a positive empty marker. Alter only the test envelope's serializer identity.
        byte[] prior = currentMarkers.get(0).clone();
        try (var input = new DataInputStream(new ByteArrayInputStream(prior))) {
            assertThat(input.readInt()).isEqualTo(4);
            input.readLong();
            input.readLong();
            for (int index = 0; index < 4; index++) input.readUTF();
            int versionOffset = prior.length - input.available();
            assertThat(input.readInt()).isEqualTo(14);
            assertThat(input.readInt()).isZero();
            ByteBuffer.wrap(prior).putInt(versionOffset, unsupportedVersion);
        }
        return List.of(prior);
    }

    static void assertHeld(JdbcWriteCommitJournal journal, JdbcStreamOffsetStore offsets, StreamState stream,
            WriteCommitEntry intent, ConnectorSession session, ConnectorOutputTableHandle output,
            List<ConnectorMetadata> connectors, LongSupplier snapshot, int unsupportedVersion) {
        assertThat(intent.cdcSource().ranges()).hasSize(1);
        var range = intent.cdcSource().ranges().get(0);
        var unchanged = Map.of(new TopicPartitionOffset(range.topic(), range.partition()), range.startOffset());
        for (var connector : connectors) {
            assertThatThrownBy(() -> new CdcWriteCommitCoordinator(journal,
                    durable -> connector.finishDistributedWrite(session, output, durable.fragments(),
                            journal.publicationContext(durable, intent.executionFencingToken())),
                    (source, fingerprint) -> { throw new AssertionError("Unqualified SDK marker was acknowledged"); })
                    .commit(intent)).hasRootCauseMessage("Unsupported Paimon SDK commit message serializer version: "
                            + unsupportedVersion + " (required 14)");
            assertThat(journal.findCdcCheckpoint(intent.tenantId(), stream.streamName(), stream.checkpointId()))
                    .hasValueSatisfying(checkpoint -> {
                        assertThat(checkpoint.state()).isEqualTo(WriteCommitState.PENDING);
                        assertThat(checkpoint.commitFingerprint()).isEqualTo(intent.commitFingerprint());
                        assertThat(checkpoint.cdcSource()).isEqualTo(intent.cdcSource());
                    });
            assertThatThrownBy(() -> offsets.acknowledgeCommitted(stream, intent.commitFingerprint()))
                    .hasMessageContaining("No exact committed CDC receipt");
            assertThat(offsets.loadOffsets(stream.streamName())).containsExactlyEntriesOf(unchanged);
            assertThat(snapshot.getAsLong()).isEqualTo(intent.baseSnapshotId());
        }
    }
}
