package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner.ManualSelection;

record MetaQualityLanceEvidence(CoordinatorMetaCatalogAuthority catalogs,SelectedTableRead selection,
        java.util.List<DataSplit> splits,String planSha256,ManualSelection manual) implements QueryStateMachine.SelectedReadPlan {
    MetaQualityLanceEvidence { splits=java.util.List.copyOf(splits); }
    org.pangrova.metastore.client.LanceQualityReaderClient.Pin pin(){
        return catalogs.protectedLance().orElseThrow().quality.held(catalogs.read(selection.tenant(),selection.principal()),selection);
    }
    ByteString approve(TaskRequest task,TaskAdmissionSealRequest seal){
        if(!CanonicalTaskAdmissionSeals.create(task).equals(seal) || !task.getSplitsList().equals(splits)
                || !task.getAttempt().getQueryOrJobId().equals(manual.child().executionId())
                || !task.getSecurity().getTenantId().equals(selection.tenant()) || !task.getSecurity().getPrincipal().equals(selection.principal())
                || !Sha256Digests.matchesSha256(task.getSubstraitPlan().toByteArray(),planSha256))
            throw new SecurityException("Original quality Lance child plan changed");
        return catalogs.protectedLance().orElseThrow().quality.approve(catalogs.read(selection.tenant(),selection.principal()),selection,task);
    }
}
