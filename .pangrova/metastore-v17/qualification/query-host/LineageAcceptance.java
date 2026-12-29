package org.pangrova.governance.runtime.lineage;

import org.pangrova.governance.lineage.openlineage.OpenLineageHttpTransport;
import org.pangrova.query.api.lineage.QueryLineageFact;

/** Stop at the actual HTTP acceptance boundary without issuing the subsequent local acknowledgement. */
public final class LineageAcceptance {
    private LineageAcceptance() {}

    public static void deliver(OpenLineageHttpTransport transport, QueryLineageFact frozen) {
        transport.send(LineageFacts.event(frozen));
    }
}
