package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.ReadTaskApproval;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.List;
import java.util.Optional;

/** A remote exchange consumes the exact protected scan admitted before the original producer placement. */
record MetaShuffleReadEvidence(SelectedTableRead selection, IcebergInputReader.Target target,
        IcebergInputReader.Input input, String planSha256, List<DataSplit> splits,
        Optional<SqlSessionState.Selection> session) implements QueryStateMachine.SelectedReadPlan {
    MetaShuffleReadEvidence {
        Sha256Digests.requireSha256(planSha256, "plan");
        splits = List.copyOf(splits);
        if (splits.isEmpty() || splits.size() > 512 || input.nativeEvidence().isEmpty() && splits.size() != 1
                || !selection.tenant().equals(target.tenant()) || !selection.principal().equals(target.principal())
                || selection.authorizationRevision() != target.authorizationRevision()
                || !selection.name().catalog().equals(target.catalog())
                || !selection.deployment().incarnation().equals(target.incarnation())
                || selection.deployment().revision() != target.catalogRevision()
                || !selection.name().schema().equals(target.schema()) || !selection.name().table().equals(target.table())
                || input.rowFilter().isPresent() || input.columns().stream().anyMatch(c -> !c.readable() || c.requiresMask())
                || splits.stream().map(DataSplit::getOpaqueLocation).distinct().count() != splits.size()) {
            throw new SecurityException("Different remote Shuffle source");
        }
        MetaTableReadAuthorization.Policy.require(selection, input);
    }

    static MetaShuffleReadEvidence require(QueryStateMachine.SelectedReadPlan plan) {
        if (plan instanceof MetaShuffleReadEvidence verified) return verified;
        if (plan instanceof MetaIcebergReadEvidence single && single.index().isEmpty() && single.quality().isEmpty()) {
            return new MetaShuffleReadEvidence(single.selection(), single.target(), single.input(), single.planSha256(),
                    List.of(single.split()), single.session());
        }
        throw new SecurityException("Missing remote Shuffle scan");
    }

    ByteString approval(TaskRequest task, ByteString worker, int port) {
        if (input.nativeEvidence().isPresent()) {
            return ReadTaskApproval.nativeRemoteShuffle(target, input, task, splits, worker, port);
        }
        return ReadTaskApproval.remoteShuffle(target, input, task, splits.get(0), worker, port);
    }
}
