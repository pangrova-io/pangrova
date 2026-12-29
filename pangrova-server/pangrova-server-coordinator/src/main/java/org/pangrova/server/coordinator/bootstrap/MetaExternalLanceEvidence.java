package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.metastore.client.ReadTaskApproval;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.Optional;

/** An admitted plan can select only the exact registered observation and original Worker incarnation. */
record MetaExternalLanceEvidence(CoordinatorMetaCatalogAuthority catalogs, SelectedTableRead selection,
        String planSha256, Optional<SqlSessionState.Selection> session) implements QueryStateMachine.SelectedReadPlan {
    ByteString approve(TaskRequest task, TaskAdmissionSealRequest seal, WorkerInfo worker) {
        var security = task.getSecurity();
        if (!CanonicalTaskAdmissionSeals.create(task).equals(seal)
                || !Sha256Digests.matchesSha256(task.getSubstraitPlan().toByteArray(), planSha256)
                || !security.getPrincipal().equals(selection.principal())
                || !security.getTenantId().equals(selection.tenant())) {
            throw new SecurityException("External read lost its admitted plan or subject");
        }
        var role = catalogs.externalLance().orElseThrow();
        if (!role.role().inventoryMatches(worker.capabilityInventory())) {
            throw new SecurityException("Worker changed Native inventory");
        }
        role.role().requireTask(task, worker.workerExecutionIdentity());
        var access = catalogs.read(selection.tenant(), selection.principal());
        var current = role.require(access, selection).current();
        return ReadTaskApproval.externalLance(current.scope(), current.registration(), task);
    }
}
