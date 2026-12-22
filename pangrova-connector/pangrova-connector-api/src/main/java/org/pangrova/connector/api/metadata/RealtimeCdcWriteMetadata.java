package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.enums.RealtimeCdcWriteQualification;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.write.CommittedWrite;

import java.util.List;

/** Optional format-owned realtime event publication SPI. Ordinary CDC mutation remains separate. */
@Experimental
public interface RealtimeCdcWriteMetadata {
    /** Check the exact target before live runtime availability. Neither rejection permits a fallback write. */
    RealtimeCdcWriteQualification realtimeCdcWriteQualification(ConnectorSession session, ConnectorTableHandle table);

    /** Allocates one original immutable event staging scope without publishing any event. */
    RealtimeCdcOutputHandle beginRealtimeCdcEvents(ConnectorSession session, ConnectorTableHandle table,
            WriteAuthorizationReceipt authorization);

    /**
     * Reopens and publishes the original staged events through the format's durable
     * runtime. Must consume the exact current-owner publication claim before
     * any write, then independently observe and append only missing event keys.
     * A replay proves the complete frozen original events before returning, and
     * never acknowledges source offsets itself.
     */
    CommittedWrite finishRealtimeCdcEvents(ConnectorSession session, RealtimeCdcOutputHandle output,
            List<byte[]> fragments, DistributedWriteCommitContext context);
}
