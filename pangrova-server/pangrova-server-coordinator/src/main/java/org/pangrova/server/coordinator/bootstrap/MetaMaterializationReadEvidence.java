package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.List;

/** Original query-local SDK traversal, not an independently forgeable task source. */
record MetaMaterializationReadEvidence(MetaMaterializationNativeRead.Context.SnapshotFiles files,
        String planSha256) implements QueryStateMachine.SelectedReadPlan {
    @Override public SelectedTableRead selection() { return files.selected(); }

    SelectedTableRead selected() { return selection(); }
    MetaMaterializationNativeRead.Context context() { return files.context(); }
    List<DataSplit> splits() { return files.splits().stream().map(split -> split.data()).toList(); }

    MetaMaterializationReadEvidence {
        Sha256Digests.requireSha256(planSha256, "materialization plan");
        if (files.selected().queryPin().orElse(null) != files.context()
                || files.splits().isEmpty() && files.context().request.dependency().isEmpty()
                || files.splits().stream().map(split -> split.data()).distinct().count() != files.splits().size()) {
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
