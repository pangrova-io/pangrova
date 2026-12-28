package org.pangrova.connector.api.plugin;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.Map;

/** Optional Worker capability for a single already-authorized append. No catalog or publication entry point. */
@Internal
public interface ManagedInsertFactory {
    record Metadata(String tableLocation, String metadataLocation, int formatVersion,
            ExactObjectRevision revision, String sha256) {}

    interface Sink extends ConnectorPageSinkProvider, AutoCloseable {
        @Override void close();
    }

    ConnectorOutputHandleCodec managedOutputCodec();

    /** The caller releases the task-private sink after Native has stopped using it. */
    Sink bindManagedInsert(Map<String, String> resolved, Metadata metadata,
            ConnectorSession session, ConnectorOutputTableHandle handle, long deadlineEpochMs);
}
