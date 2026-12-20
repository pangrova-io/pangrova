package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.Optional;

/** A separately enrolled external registration read, available only to the original authenticated SQL query. */
@Experimental
public interface ExternalRegistrationReadDiscovery {
    /** A Lance observation has no managed table UUID. */
    static String lanceIdentity(String digest, String closure) {
        if (!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(digest)
                || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(closure)) {
            throw new IllegalArgumentException("Invalid signed external Lance selection");
        }
        return "lance-external-v241:" + digest + ":" + closure;
    }

    /** Recognize only the original protected external selection contracts. */
    static boolean isExternalRead(ConnectorReadSelection read) {
        return ExternalPaimonReadSnapshot.isExternalRead(read)
                || read.sourceIdentity().matches("lance-external-v241:[0-9a-f]{64}:[0-9a-f]{64}");
    }

    /** Bind a proven observation digest to the original post-policy read. */
    static boolean hasRegistration(ConnectorReadSelection read, String digest) {
        return ExternalPaimonReadSnapshot.hasRegistration(read, digest)
                || (org.pangrova.common.crypto.Sha256Digests.isSha256Hex(digest)
                    && read.sourceIdentity().startsWith("lance-external-v241:" + digest + ":")
                    && isExternalRead(read));
    }

    Optional<ConnectorReadSelection> declaration(ConnectorSession session, SchemaTableName table,
            ConnectorReadDiscovery.SelectCheck check);

    ExternalTableMetadataFormat.FrozenRead plan(ConnectorSession session, SchemaTableName table,
            ConnectorReadDiscovery.SelectCheck check, ConnectorReadSelection selection, SplitPlanningBudget budget);
}
