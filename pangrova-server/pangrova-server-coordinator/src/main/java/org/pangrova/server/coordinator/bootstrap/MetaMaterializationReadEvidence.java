package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.List;

/** Original query-local SDK traversal, not an independently forgeable task source. */
record MetaMaterializationReadEvidence(SelectedTableRead selected, MetaMaterializationNativeRead.Context context,
        String planSha256, List<DataSplit> splits) implements QueryStateMachine.SelectedReadPlan {
    @Override public SelectedTableRead selection() { return selected; }

    MetaMaterializationReadEvidence {
        Sha256Digests.requireSha256(planSha256, "materialization plan");
        splits = List.copyOf(splits);
        if (selected.queryPin().orElse(null) != context || splits.isEmpty()
                || java.util.Set.copyOf(splits).size() != splits.size()) {
            throw new SecurityException("Changed original private materialization stage");
        }
    }

    static MetaMaterializationReadEvidence require(QueryStateMachine state) {
        if (!(state.requireSelectedReadPlan() instanceof MetaMaterializationReadEvidence evidence)) {
            throw new SecurityException("Missing original materialization stage");
        }
        return evidence;
    }
}
