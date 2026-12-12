package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.write.CommittedWrite;

import java.util.List;

/**
 * Separately qualified original event publication role; it accepts only durable staged receipts, never arbitrary rows.
 */
@Experimental
public interface RealtimeCdcPublicationControl {
    /** Same-version deployment and Native event execution qualification; default catalog presence is insufficient. */
    boolean realtimeEventsQualified();

    /** Independently observes the exact accepted manifest's actual official event-store incarnation and schema. */
    String observeRealtimeEventStore(ConnectorSession session, AcceptedSourceSnapshot acceptedBase,
            WriteAuthorizationReceipt authorization);

    /**
     * Joins the exact current fenced journal claim, original staged object identities and independent
     * Native SDK freeze/reopen proofs. No offsets are acknowledged and no ordinary snapshot is fabricated.
     */
    CommittedWrite publishRealtimeEvents(ConnectorSession session, RealtimeCdcEventAllocation allocation,
            List<byte[]> fragments, DistributedWriteCommitContext context);
}
