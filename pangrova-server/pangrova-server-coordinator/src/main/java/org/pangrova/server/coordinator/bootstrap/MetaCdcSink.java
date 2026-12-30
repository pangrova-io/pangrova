package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.streaming.CdcWriteAuthority.CdcWritePlan;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.persistence.query.api.commit.CdcPreparedExecution;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.streaming.api.checkpoint.StreamState;

import java.util.UUID;

/** The checkpoint follows the stable target, while the task must select the format's exact physical identity. */
sealed interface MetaCdcSink extends AutoCloseable permits MetaCdcTarget, MetaEventCdcTarget {
    static MetaCdcSink open(MetaManagedInsert deployment, Scope scope, StreamState stream,
            NativeDatasetControlBootstrap nativeControl) {
        return switch (stream.targetKind()) {
            case EVENT_TABLE -> MetaEventCdcTarget.open(deployment, scope, stream, nativeControl);
            case BUSINESS_ROWS -> MetaCdcTarget.open(deployment, scope, stream);
        };
    }

    UUID stableId();
    String physicalId();
    long version();
    CdcWritePlan plan();
    ConnectorSession session();
    void prepare(MetaScheduledCdc scheduled, MetaScheduledCdc.Grant grant, TaskRequest request);
    MetaWriteJournal.Selected publish(MetaScheduledCdc.Grant grant, CdcPreparedExecution prepared,
            MetaWriteQualityGate quality, MetaWriteJournal journal, TaskRequest issued);
    @Override void close();
}
