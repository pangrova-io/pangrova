package org.pangrova.coordinator.streaming;

import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle;
import org.pangrova.connector.api.metadata.RealtimeCdcWriteMetadata;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;

/** Ordinary first publication and recovery both enter the same original event-table journal authority. */
public final class RealtimeCdcPublication {
    private RealtimeCdcPublication() {}

    /** Call only from the original pending write owner; the format proves any earlier ambiguous success. */
    public static void publish(WriteCommitJournal journal, ConnectorMetadata metadata, ConnectorSession session,
            ConnectorOutputTableHandle output, WriteCommitEntry intent, long token) {
        if (intent.cdcSource() == null || !RealtimeCdcOutputHandle.MODE.equals(intent.writeMode())
                || !(output instanceof RealtimeCdcOutputHandle events)
                || !(metadata instanceof RealtimeCdcWriteMetadata publisher)) {
            throw new IllegalArgumentException("Realtime event publication needs its original CDC allocation");
        }
        var context = journal.realtimeEventPublicationContext(intent, token);
        publisher.finishRealtimeCdcEvents(session, events, intent.fragments(), context);
    }
}
