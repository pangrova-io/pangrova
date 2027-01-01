package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.session.ConnectorSession;

/** Foreground ordinary Lance lookup. An admitted query is required on every call. */
public interface LanceServingSnapshots {
    /** Zero selects the current published head. A positive version requires that exact publication. */
    SourceSnapshot ordinarySnapshot(ConnectorSession session, SourceTableKey key, long version);

    /** Reopen the accepted member receipts for this publication, without granting any row access. */
    AcceptedSourceClosure ordinaryClosure(ConnectorSession session, SourceTableKey key, AcceptedSourceSnapshot snapshot);
}
