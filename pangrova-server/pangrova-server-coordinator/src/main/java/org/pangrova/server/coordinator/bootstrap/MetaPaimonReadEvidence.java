package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.metastore.client.ReadTaskApproval;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.Optional;

/** Only the originally selected SDK split can consume its exact foreground admission. */
record MetaPaimonReadEvidence(CoordinatorMetaCatalogAuthority catalogs, SelectedTableRead selection,
        String planSha256, DataSplit split, int ordinal, Optional<SqlSessionState.Selection> session)
        implements QueryStateMachine.SelectedReadPlan {
    ByteString approve(TaskRequest task, TaskAdmissionSealRequest seal) {
        if (!CanonicalTaskAdmissionSeals.create(task).equals(seal)
                || !Sha256Digests.matchesSha256(task.getSubstraitPlan().toByteArray(), planSha256)
                || task.getSplitsCount() != 1 || !task.getSplits(0).equals(split)) {
            throw new SecurityException("Paimon read differs from its admitted plan or original split");
        }
        var access = catalogs.read(selection.tenant(), selection.principal());
        var row = catalogs.paimon().orElseThrow().current(access, selection);
        return ReadTaskApproval.paimonRead(row, task, ordinal);
    }
}
