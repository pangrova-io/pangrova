package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import java.util.Optional;

/** No registration alias or late source/plan substitution may sign this task. */
record MetaProtectedLanceEvidence(CoordinatorMetaCatalogAuthority catalogs,SelectedTableRead selection,java.util.List<DataSplit> splits,
        String planSha256,Optional<SqlSessionState.Selection> session) implements QueryStateMachine.SelectedReadPlan {
    MetaProtectedLanceEvidence { splits=java.util.List.copyOf(splits); }
    ByteString approve(TaskRequest task,TaskAdmissionSealRequest seal){
        if(!CanonicalTaskAdmissionSeals.create(task).equals(seal) || !task.getSplitsList().equals(splits)
                || !task.getAttempt().getQueryOrJobId().equals(selection.queryPin().orElseThrow().queryId())
                || !task.getSecurity().getTenantId().equals(selection.tenant()) || !task.getSecurity().getPrincipal().equals(selection.principal())
                || !Sha256Digests.matchesSha256(task.getSubstraitPlan().toByteArray(),planSha256))throw new SecurityException("Protected Lance task changed");
        var a=catalogs.read(selection.tenant(),selection.principal());
        return catalogs.protectedLance().orElseThrow().approval(a,selection,task);
    }
}
