package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.sql.Connection;
import java.sql.SQLException;

/** Read-only original planner issuance inside the already authenticated maintenance transaction. */
final class JdbcLancePlanningIssuance {
    private JdbcLancePlanningIssuance() {}

    static TaskAdmissionSealRequest requireOriginal(Connection connection, LanceRecordedPlanningCommand command,
            ExecutionAnchor owner, String registeredWorkerId, WorkerExecutionIdentity registeredWorker,
            long exactDeadline) throws SQLException {
        if (connection.getAutoCommit() || !command.run().toString().equals(owner.executionId())) {
            throw new IllegalStateException("Planning journal lookup requires the original owner transaction");
        }
        try (var query = connection.prepareStatement("""
                SELECT j.admission_seal FROM task_state_journal j
                WHERE j.query_id=? AND j.task_id=? AND j.state='SCHEDULED' AND j.report_sequence=0
                  AND j.worker_id=? AND j.coordinator_id=? AND j.owner_incarnation=? AND j.owner_fencing_token=?
                  AND octet_length(j.admission_seal) BETWEEN 1 AND 65536
                ORDER BY j.id LIMIT 2 FOR SHARE OF j
                """)) {
            int i = 1;
            query.setString(i++, owner.executionId());
            query.setString(i++, command.taskId());
            query.setString(i++, registeredWorkerId);
            query.setString(i++, owner.ownerId());
            query.setString(i++, owner.ownerIncarnation());
            query.setLong(i, owner.fencingToken());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("No journal issuance for the original Lance planner");
                var seal = parse(row.getBytes(1));
                var attempt = seal.getAttempt();
                var issued = attempt.getExecutionOwner();
                if (row.next() || !registeredWorker.toProto().equals(attempt.getWorkerExecutionIdentity())
                        || !owner.ownerId().equals(issued.getOwnerId())
                        || !owner.ownerIncarnation().equals(issued.getOwnerIncarnation())
                        || owner.fencingToken() != issued.getFencingToken()) {
                    throw new IllegalStateException("Lance planner journal differs from its exact registered owner");
                }
                command.requireSeal(seal, exactDeadline);
                return seal;
            }
        }
    }

    private static TaskAdmissionSealRequest parse(byte[] stored) {
        try {
            return TaskAdmissionSealRequest.parseFrom(stored);
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalStateException("Malformed original Lance planning journal seal", failure);
        }
    }
}
