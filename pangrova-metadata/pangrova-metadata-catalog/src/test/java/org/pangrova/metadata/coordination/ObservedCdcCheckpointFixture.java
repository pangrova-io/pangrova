package org.pangrova.metadata.coordination;

import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;

import javax.sql.DataSource;
import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;

final class ObservedCdcCheckpointFixture {
    private ObservedCdcCheckpointFixture() {}

    static CdcSourceIncarnation source(String checkpoint) {
        return new CdcSourceIncarnation("kafka", "fixture-" + checkpoint);
    }

    /** This metadata module owns no streaming DAO dependency; use the actual original checkpoint rows. */
    static void initialize(DataSource dataSource, CdcSourceCommitIdentity source) throws SQLException {
        var physical = source.physicalSource().orElseThrow();
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try (var statement = connection.prepareStatement("""
                    INSERT INTO ingestion_stream_state (stream_name, tenant_id, checkpoint_id, lifecycle_state,
                        target_table, source_provider, source_properties, source_format, created_at, updated_at)
                    VALUES (?, 'tenant-a', ?, 'RUNNING', 'iceberg.analytics.events', ?, '', 'debezium-json', now(), now())
                    """)) {
                statement.setString(1, source.streamId());
                statement.setString(2, source.sourceEpoch());
                statement.setString(3, physical.provider());
                assertThat(statement.executeUpdate()).isEqualTo(1);
            }
            try (var statement = connection.prepareStatement("""
                    UPDATE ingestion_stream_state SET source_incarnation=? WHERE stream_name=? AND checkpoint_id=?
                    """)) {
                statement.setString(1, physical.incarnation());
                statement.setString(2, source.streamId());
                statement.setString(3, source.sourceEpoch());
                assertThat(statement.executeUpdate()).isEqualTo(1);
            }
            try (var statement = connection.prepareStatement("""
                    INSERT INTO ingestion_stream_offsets
                        (stream_name,topic,partition_id,committed_offset,updated_at,initial_position)
                    VALUES (?,?,?,?,now(),jsonb_build_object(
                        'checkpointId',?::text,'provider',?::text,'origin','EARLIEST',
                        'beginOffset',?::bigint,'endOffset',?::bigint,'nextOffset',?::bigint))
                    """)) {
                for (var range : source.ranges()) {
                    statement.setString(1, source.streamId());
                    statement.setString(2, range.topic());
                    statement.setInt(3, range.partition());
                    statement.setLong(4, range.startOffset());
                    statement.setString(5, source.sourceEpoch());
                    statement.setString(6, physical.provider());
                    statement.setLong(7, range.startOffset());
                    statement.setLong(8, range.endOffset());
                    statement.setLong(9, range.startOffset());
                    statement.addBatch();
                }
                assertThat(statement.executeBatch()).containsOnly(1);
            }
            connection.commit();
        }
    }
}
