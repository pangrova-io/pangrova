package org.pangrova.client.jdbc;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.channels.Channels;
import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.client.jdbc.NativeMetadataProtocolPeer.CATALOGS;
import static org.pangrova.client.jdbc.NativeMetadataProtocolPeer.EMPTY_TABLES;

class JdbcArrowExportTest {
    @Test
    void streamsBoundAndEmptyResultsWithoutLosingSchemaOrClosingOutput() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer();
             var connection = peer.connect();
             var statement = connection.createStatement().unwrap(PangrovaStatement.class);
             var bound = connection.prepareStatement("SELECT ?").unwrap(PangrovaPreparedStatement.class);
             var allocator = new RootAllocator(8 << 20)) {
            peer.names("SELECT 42", "value", "answer");
            var result = new ByteArrayOutputStream();
            var channel = Channels.newChannel(result);
            assertThatThrownBy(() -> bound.exportArrowIpc(channel)).isInstanceOf(SQLException.class);
            peer.delayPhysicalDrain(2);
            bound.setInt(1, 42);
            assertThat(bound.exportArrowIpc(channel)).isOne();
            assertThat(channel.isOpen()).isTrue();
            assertThat(bound.getResultSet()).isNull();
            assertThat(bound.lastAcceptedSubmission()).isPresent();
            try (var reader = new ArrowStreamReader(new ByteArrayInputStream(result.toByteArray()), allocator)) {
                assertThat(reader.loadNextBatch()).isTrue();
                assertThat(reader.getVectorSchemaRoot().getVector("value").getObject(0).toString()).isEqualTo("answer");
                assertThat(reader.loadNextBatch()).isFalse();
            }
            result.reset();
            assertThat(statement.exportArrowIpc(EMPTY_TABLES, channel)).isZero();
            assertThat(statement.getUpdateCount()).isEqualTo(-1);
            try (var reader = new ArrowStreamReader(new ByteArrayInputStream(result.toByteArray()), allocator)) {
                assertThat(reader.getVectorSchemaRoot().getVector("table_name")).isNotNull();
                while (reader.loadNextBatch()) assertThat(reader.getVectorSchemaRoot().getRowCount()).isZero();
            }
            peer.assertSequentialDrain();
            assertThat(peer.commands()).containsExactly("SELECT 42", EMPTY_TABLES);
            assertThat(peer.cancellations()).isZero();
        }
    }

    @Test
    void lateServerFailureInvalidatesCompleteDraft() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer();
             var connection = peer.connect();
             var statement = connection.createStatement().unwrap(PangrovaStatement.class)) {
            peer.failAfterRows(CATALOGS);
            var bytes = new ByteArrayOutputStream();
            var channel = Channels.newChannel(bytes);
            assertThatThrownBy(() -> statement.exportArrowIpc(CATALOGS, channel))
                    .isInstanceOf(SQLException.class).hasMessageContaining("Actual terminal metadata failure");
            assertThat(bytes.size()).isPositive();
            assertThat(channel.isOpen()).isTrue();
            assertThat(peer.commands()).containsExactly(CATALOGS);
        }
    }

    @Test
    void rejectsClosedSinkBeforeSubmissionAndCancelsOnWriteFailure() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer();
             var connection = peer.connect();
             var statement = connection.createStatement().unwrap(PangrovaStatement.class)) {
            var closed = Channels.newChannel(OutputStream.nullOutputStream());
            closed.close();
            assertThatThrownBy(() -> statement.exportArrowIpc(CATALOGS, closed)).isInstanceOf(SQLException.class);
            assertThat(peer.commands()).isEmpty();
            var broken = Channels.newChannel(new OutputStream() {
                @Override public void write(int value) throws IOException {
                    throw new IOException("draft write failed");
                }
            });
            assertThatThrownBy(() -> statement.exportArrowIpc(CATALOGS, broken))
                    .isInstanceOf(SQLException.class).hasRootCauseMessage("draft write failed");
            assertThat(broken.isOpen()).isTrue();
            assertThat(peer.commands()).containsExactly(CATALOGS);
            assertThat(peer.cancellations()).isOne();
            peer.assertSequentialDrain();
        }
    }
}
