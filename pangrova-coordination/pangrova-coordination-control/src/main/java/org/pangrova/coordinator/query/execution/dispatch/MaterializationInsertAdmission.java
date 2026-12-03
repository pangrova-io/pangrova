package org.pangrova.coordinator.query.execution.dispatch;

import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.execution.authority.MaterializationScanScope;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.query.api.session.QuerySession;

/** Sole internal qualification of the actual protected materialization INSERT, not a general DML callback. */
@FunctionalInterface
public interface MaterializationInsertAdmission {
    /** Receives the same protected INPUT and compiler used by the ordinary DML pipeline. */
    Prepared prepare(QuerySession session, PlannedQuery protectedInsert, SqlCompiler compiler);

    @FunctionalInterface
    interface Prepared {
        /** Persists original evidence after SDK allocation but before write context publication or Worker dispatch. */
        MaterializationScanScope persist(ConnectorOutputTableHandle handle, WriteOutputBinding issued,
                WriteAuthorizationReceipt authorization);
    }
}
