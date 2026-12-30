package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.query.lifecycle.QueryStateMachine;

/** Original verified no-snapshot source bound to the exact final Native write plan. */
record MetaEmptyMaterializationEvidence(MetaIcebergEmptyRead selection,String planSha256)
        implements QueryStateMachine.EmptyMaterializationPlan {
    MetaEmptyMaterializationEvidence {
        java.util.Objects.requireNonNull(selection);
        Sha256Digests.requireSha256(planSha256,"empty private materialization plan");
    }
    static MetaEmptyMaterializationEvidence require(QueryStateMachine state) {
        if (!(state.requireEmptyMaterializationPlan() instanceof MetaEmptyMaterializationEvidence value)) {
            throw new SecurityException("Missing original empty materialization proof");
        }
        return value;
    }
}
