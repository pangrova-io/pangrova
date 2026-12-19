package org.pangrova.persistence.workflow.postgresql.maintenance;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcWorkerCompactionFence;
import org.pangrova.persistence.query.postgresql.state.JdbcTaskIssuanceTransaction;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.table.api.exception.TableControlException;

import javax.sql.DataSource;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Atomically enrolls existing maintenance groups with their physical Worker task issuances.
 * The caller must await this transaction before dispatch. This neither issues a
 * network task nor proves format publication, task departure, or object cleanup.
 */
public final class JdbcCompactionWorkerAuthority implements CompactionWorkerTaskAuthority {
    private final DataSource dataSource;

    public JdbcCompactionWorkerAuthority(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    @Override
    public boolean enroll(TaskStateEvent event, byte[] canonicalRequest) {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(canonicalRequest);
        if (canonicalRequest.length == 0 || canonicalRequest.length > MAX_STAGE_REQUEST_BYTES) {
            throw new IllegalArgumentException("Compaction stage request exceeds the bounded control envelope");
        }
        try {
            return enroll(event, TaskRequest.parseFrom(canonicalRequest), canonicalRequest);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed compaction stage request", malformed);
        }
    }

    /** Read the single known group and its exact journal event, not all run tasks. */
    @Override
    public Optional<Original> original(UUID runId, long pageOrdinal, long groupOrdinal, UUID groupAttemptId) {
        try (Connection connection = dataSource.getConnection();
                var select = connection.prepareStatement("""
                SELECT i.issuance_event_id,i.drained_at,t.id,t.event_id,t.task_id,t.worker_id,t.coordinator_id,
                    t.timestamp_ms,t.stage_id,t.worker_host,t.worker_http_port,t.owner_incarnation,
                    t.owner_fencing_token,t.admission_seal,t.state,t.report_sequence,
                    t.canonical_drain_identity->>'attemptSha256' AS attempt_sha,
                    t.canonical_drain_identity->>'remoteShuffle' AS remote_shuffle
                FROM compaction_group_attempts g
                LEFT JOIN compaction_group_worker_issuances i USING(run_id,page_ordinal,group_ordinal)
                LEFT JOIN task_state_journal t ON t.event_id=g.attempt_id
                WHERE g.run_id=? AND g.page_ordinal=? AND g.group_ordinal=? AND g.attempt_id=?
                """)) {
            select.setObject(1, runId);
            select.setLong(2, pageOrdinal);
            select.setLong(3, groupOrdinal);
            select.setObject(4, groupAttemptId);
            try (var rows = select.executeQuery()) {
                if (!rows.next()) throw stale();
                UUID association = rows.getObject("issuance_event_id", UUID.class);
                UUID eventId = rows.getObject("event_id", UUID.class);
                boolean drained = rows.getTimestamp("drained_at") != null;
                if (eventId == null && association == null) return Optional.empty();
                if (association != null && !association.equals(groupAttemptId)) throw stale();
                Optional<TaskStateEvent> event = Optional.empty();
                if (eventId != null) {
                    String taskId = CompactionWorkerTaskAuthority.taskId(groupAttemptId);
                    var seal = TaskAdmissionSealRequest.parseFrom(rows.getBytes("admission_seal"));
                    CanonicalTaskAdmissionSeals.validate(seal, taskId);
                    if (!"SCHEDULED".equals(rows.getString("state")) || rows.getLong("report_sequence") != 0
                            || !"false".equals(rows.getString("remote_shuffle"))
                            || !taskId.equals(rows.getString("task_id"))
                            || !runId.toString().equals(seal.getAttempt().getQueryOrJobId())
                            || !Objects.equals(rows.getString("attempt_sha"),
                                Sha256Digests.sha256Hex(seal.getAttempt().toByteArray()))) {
                        throw stale();
                    }
                    event = Optional.of(new TaskStateEvent(new JournalEventContext(eventId,
                            rows.getLong("timestamp_ms"), rows.getString("coordinator_id")),
                            runId.toString(), taskId, rows.getString("worker_id"), "SCHEDULED",
                            rows.getInt("stage_id"), 0,
                            new TaskIssuance(rows.getString("worker_host"), rows.getInt("worker_http_port"),
                                    rows.getString("owner_incarnation"), rows.getLong("owner_fencing_token"),
                                    rows.getBytes("admission_seal"), null, null,
                                    new TaskIssuance.DrainIdentity(rows.getString("attempt_sha"), false))));
                }
                return Optional.of(new Original(rows.getLong("id"), event, association != null, drained));
            }
        } catch (SQLException | InvalidProtocolBufferException failure) {
            throw new TableControlException("Cannot read original compaction task issuance", failure);
        }
    }

    @Override
    public Optional<CanonicalRequest> originalRequest(UUID runId, long pageOrdinal, long groupOrdinal,
            UUID groupAttemptId) {
        try (Connection connection = dataSource.getConnection();
                var select = connection.prepareStatement("""
                SELECT i.canonical_request,i.seal_sha256,t.admission_seal
                FROM compaction_group_worker_issuances i
                JOIN task_state_journal t ON t.event_id=i.issuance_event_id
                WHERE i.run_id=? AND i.page_ordinal=? AND i.group_ordinal=? AND i.issuance_event_id=?
                    AND i.drained_at IS NULL
                """)) {
            select.setObject(1, runId);
            select.setLong(2, pageOrdinal);
            select.setLong(3, groupOrdinal);
            select.setObject(4, groupAttemptId);
            try (var rows = select.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                byte[] bytes = rows.getBytes("canonical_request");
                var request = TaskRequest.parseFrom(bytes);
                var work = CompactionStageCodec.decodeTask(request);
                var seal = CanonicalTaskAdmissionSeals.create(request);
                if (!runId.equals(work.attempt().plan().run().runId())
                        || pageOrdinal != work.pageOrdinal()
                        || groupOrdinal != work.attempt().group().ordinal()
                        || !groupAttemptId.equals(work.attempt().attemptId())
                        || !Sha256Digests.equalSha256(rows.getString("seal_sha256"),
                                Sha256Digests.sha256Hex(seal.toByteArray()))
                        || !java.util.Arrays.equals(rows.getBytes("admission_seal"), seal.toByteArray())) {
                    throw stale();
                }
                return Optional.of(new CanonicalRequest(bytes));
            }
        } catch (SQLException | InvalidProtocolBufferException failure) {
            throw new TableControlException("Cannot reopen original compaction task request", failure);
        }
    }

    @Override
    public Optional<StageEvidence> stageEvidence(UUID runId, long pageOrdinal, long groupOrdinal, UUID groupAttemptId) {
        try (Connection connection = dataSource.getConnection()) {
            return verifiedStage(connection, runId, pageOrdinal, groupOrdinal, groupAttemptId)
                    .map(VerifiedStage::evidence);
        } catch (SQLException failure) {
            throw new TableControlException("Cannot recover exact compaction stage output", failure);
        }
    }

    /** Use the original sealed Worker reports in the same transaction as the successor authority. */
    public static void settleIcebergTail(Connection connection, CompactionPlanningRequest request)
            throws SQLException {
        JdbcCompactionPageAuthority.settleIcebergTail(connection, request.run(), (ordinal, attempt) -> {
            var table = request.key().table();
            var work = new CompactionStageCodec.Work(
                    request.catalog(), table.schema(), table.table(), ordinal, attempt);
            var stage = verifiedStage(connection, request.run().runId(), ordinal, attempt.group().ordinal(),
                    attempt.attemptId()).orElseThrow(JdbcCompactionWorkerAuthority::stale);
            if (!stage.work().equals(work)) throw stale();
            return stage.receipt();
        });
    }

    private record VerifiedStage(
            StageEvidence evidence, CompactionStageCodec.Work work, CompactionStage.Receipt receipt) {}

    private static Optional<VerifiedStage> verifiedStage(Connection connection, UUID runId, long pageOrdinal,
            long groupOrdinal, UUID groupAttemptId) {
        try (var select = connection.prepareStatement("""
                SELECT i.canonical_request,i.seal_sha256,t.compaction_stage_output
                FROM compaction_group_worker_issuances i
                JOIN task_state_journal t ON t.query_id=i.run_id::text AND t.task_id=i.task_id
                    AND t.compaction_stage_output->>'issuanceEventId'=i.issuance_event_id::text
                WHERE i.run_id=? AND i.page_ordinal=? AND i.group_ordinal=? AND i.issuance_event_id=?
                """)) {
            select.setObject(1, runId);
            select.setLong(2, pageOrdinal);
            select.setLong(3, groupOrdinal);
            select.setObject(4, groupAttemptId);
            try (var rows = select.executeQuery()) {
                if (!rows.next()) {
                    return Optional.empty();
                }
                byte[] original = rows.getBytes("canonical_request");
                var request = TaskRequest.parseFrom(original);
                var work = CompactionStageCodec.decodeTask(request);
                var seal = CanonicalTaskAdmissionSeals.create(request);
                var output = CanonicalJsonMapper.readValue(rows.getBytes("compaction_stage_output"),
                        TaskStateEvent.CompactionOutput.class);
                var receipt = CompactionStageCodec.requireStageReport(request,
                        TaskReport.parseFrom(output.canonicalReport()));
                if (!groupAttemptId.equals(output.issuanceEventId())
                        || !groupAttemptId.equals(work.attempt().attemptId())
                        || !runId.equals(work.attempt().plan().run().runId())
                        || pageOrdinal != work.pageOrdinal() || groupOrdinal != work.attempt().group().ordinal()
                        || !Sha256Digests.equalSha256(rows.getString("seal_sha256"),
                                Sha256Digests.sha256Hex(seal.toByteArray()))
                        || !receipt.outputInventorySha256().equals(output.outputInventorySha256())
                        || !receipt.receiptReference().equals(output.receiptReference())
                        || receipt.outputFiles() != output.outputFiles()
                        || receipt.outputBytes() != output.outputBytes()
                        || rows.next()) {
                    throw stale();
                }
                return Optional.of(new VerifiedStage(new StageEvidence(original, output), work, receipt));
            }
        } catch (SQLException | IOException failure) {
            throw new TableControlException("Cannot recover exact compaction stage output", failure);
        }
    }

    private boolean enroll(TaskStateEvent event, TaskRequest request, byte[] canonicalRequest) {
        UUID issuanceEventId = event.context().eventId();
        String workerId = event.workerId();
        var work = CompactionStageCodec.decodeTask(request);
        var seal = CanonicalTaskAdmissionSeals.create(request);
        var attempt = seal.getAttempt();
        var owner = attempt.getExecutionOwner();
        var worker = attempt.getWorkerExecutionIdentity();
        var run = work.attempt().plan().run();
        if (!issuanceEventId.equals(work.attempt().attemptId())
                || !CompactionWorkerTaskAuthority.taskId(work.attempt().attemptId()).equals(attempt.getTaskId())
                || request.getSerializedSize() > MAX_STAGE_REQUEST_BYTES) throw stale();
        String sealSha = Sha256Digests.sha256Hex(seal.toByteArray());
        String attemptSha = Sha256Digests.sha256Hex(attempt.toByteArray());
        var issuance = event.issuance();
        if (issuance == null || !event.queryId().equals(run.runId().toString())
                || !event.taskId().equals(attempt.getTaskId())
                || !event.context().coordinatorId().equals(owner.getOwnerId())
                || !issuance.ownerIncarnation().equals(owner.getOwnerIncarnation())
                || issuance.fencingToken() != owner.getFencingToken()
                || !java.util.Arrays.equals(issuance.admissionSeal(), seal.toByteArray())
                || issuance.physicalWrite() != null || issuance.managedSourceReads() != null
                || !new TaskIssuance.DrainIdentity(attemptSha, false).equals(issuance.drainIdentity())) {
            throw stale();
        }

        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                requireGroup(connection, work);
                JdbcWorkerCompactionFence.requireCurrent(connection, work.attempt().plan().run());
                // An existing exact association is immutable, including its first drain.
                Boolean pending = find(connection, work, issuanceEventId, workerId, request, sealSha, attemptSha,
                        canonicalRequest);
                boolean first = pending == null;
                if (first) {
                    // One transaction: the exact journal row must be visible to the association
                    // constraint, but cannot become independently durable.
                    JdbcTaskIssuanceTransaction.append(connection, event);
                    requireLiveIssuance(connection, issuanceEventId, workerId, seal);
                    try (var insert = connection.prepareStatement("""
                            INSERT INTO compaction_group_worker_issuances
                                (run_id,page_ordinal,group_ordinal,issuance_event_id,task_id,worker_id,
                                 worker_admission_domain,worker_incarnation,coordinator_id,coordinator_incarnation,
                                 coordinator_fencing_token,seal_sha256,attempt_sha256,canonical_request)
                            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                            """)) {
                        int parameter = 1;
                        insert.setObject(parameter++, run.runId());
                        insert.setLong(parameter++, work.pageOrdinal());
                        insert.setLong(parameter++, work.attempt().group().ordinal());
                        insert.setObject(parameter++, issuanceEventId);
                        insert.setString(parameter++, attempt.getTaskId());
                        insert.setString(parameter++, workerId);
                        insert.setString(parameter++, worker.getAdmissionDomainId());
                        insert.setString(parameter++, worker.getIncarnationId());
                        insert.setString(parameter++, owner.getOwnerId());
                        insert.setString(parameter++, owner.getOwnerIncarnation());
                        insert.setLong(parameter++, owner.getFencingToken());
                        insert.setString(parameter++, sealSha);
                        insert.setString(parameter++, attemptSha);
                        insert.setBytes(parameter, canonicalRequest);
                        if (insert.executeUpdate() != 1) throw stale();
                    }
                    pending = Boolean.TRUE;
                } else if (pending) {
                    requireLiveIssuance(connection, issuanceEventId, workerId, seal);
                    pending = find(connection, work, issuanceEventId, workerId, request, sealSha, attemptSha,
                            canonicalRequest);
                }
                connection.commit();
                return first && pending;
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new TableControlException("Cannot enroll original compaction Worker issuance", failure);
        }
    }

    private static void requireGroup(Connection connection, CompactionStageCodec.Work work) throws SQLException {
        var plan = work.attempt().plan();
        var run = plan.run();
        // Lock the maintenance run before enrolling, in the same order as page settlement.
        try (var select = connection.prepareStatement("""
                SELECT p.page_content,g.attempt_id FROM table_control_maintenance_run r
                JOIN compaction_pages p ON p.run_id=r.run_id
                JOIN compaction_group_attempts g ON g.run_id=p.run_id AND g.page_ordinal=p.page_ordinal
                WHERE r.run_id=? AND r.table_id=? AND r.state='RUNNING' AND r.operation IN ('COMPACT','OPTIMIZE')
                    AND r.version_before=? AND p.page_ordinal=? AND p.settled_at IS NULL
                    AND g.group_ordinal=? AND g.settled_at IS NULL
                FOR UPDATE OF r
                """)) {
            select.setObject(1, run.runId());
            select.setObject(2, run.tableId());
            select.setString(3, run.versionBefore());
            select.setLong(4, work.pageOrdinal());
            select.setLong(5, work.attempt().group().ordinal());
            try (var rows = select.executeQuery()) {
                if (!rows.next()) throw stale();
                var page = CompactionPlanPageCodec.fromJson(rows.getString(1));
                if (!page.cursor().plan().equals(plan) || !page.groups().contains(work.attempt().group())
                        || !work.attempt().attemptId().equals(rows.getObject(2, UUID.class))) {
                    throw stale();
                }
            }
        }
    }

    private static Boolean find(Connection connection, CompactionStageCodec.Work work, UUID issuanceEventId,
            String workerId, TaskRequest request, String sealSha, String attemptSha,
            byte[] canonicalRequest) throws SQLException {
        var attempt = request.getAttempt();
        var worker = attempt.getWorkerExecutionIdentity();
        var owner = attempt.getExecutionOwner();
        try (var select = connection.prepareStatement("""
                SELECT issuance_event_id,task_id,worker_id,worker_admission_domain,worker_incarnation,
                    coordinator_id,coordinator_incarnation,coordinator_fencing_token,
                    seal_sha256,attempt_sha256,drained_at,canonical_request
                FROM compaction_group_worker_issuances WHERE run_id=? AND page_ordinal=? AND group_ordinal=?
                """)) {
            select.setObject(1, work.attempt().plan().run().runId());
            select.setLong(2, work.pageOrdinal());
            select.setLong(3, work.attempt().group().ordinal());
            try (var rows = select.executeQuery()) {
                if (!rows.next()) return null;
                if (!issuanceEventId.equals(rows.getObject("issuance_event_id", UUID.class))
                        || !attempt.getTaskId().equals(rows.getString("task_id"))
                        || !workerId.equals(rows.getString("worker_id"))
                        || !worker.getAdmissionDomainId().equals(rows.getString("worker_admission_domain"))
                        || !worker.getIncarnationId().equals(rows.getString("worker_incarnation"))
                        || !owner.getOwnerId().equals(rows.getString("coordinator_id"))
                        || !owner.getOwnerIncarnation().equals(rows.getString("coordinator_incarnation"))
                        || owner.getFencingToken() != rows.getLong("coordinator_fencing_token")
                        || !Sha256Digests.equalSha256(sealSha, rows.getString("seal_sha256"))
                        || !Sha256Digests.equalSha256(attemptSha, rows.getString("attempt_sha256"))
                        || !java.util.Arrays.equals(canonicalRequest, rows.getBytes("canonical_request"))) {
                    throw stale();
                }
                return rows.getTimestamp("drained_at") == null;
            }
        }
    }

    private static void requireLiveIssuance(Connection connection, UUID issuanceEventId, String workerId,
            TaskAdmissionSealRequest seal) throws SQLException {
        var worker = seal.getAttempt().getWorkerExecutionIdentity();
        try (var select = connection.prepareStatement("""
                SELECT 1 FROM task_state_journal t
                JOIN execution_anchor a ON a.execution_id=t.query_id
                JOIN worker_registry w ON w.worker_id=t.worker_id
                WHERE t.event_id=? AND t.admission_seal=? AND t.worker_id=?
                    AND t.recovery_drain_receipt IS NULL
                    AND a.owner_id=t.coordinator_id AND a.owner_incarnation=t.owner_incarnation
                    AND a.fencing_token=t.owner_fencing_token AND a.expires_at>clock_timestamp()
                    AND a.recovery_drain_state<>2
                    AND w.host=t.worker_host AND w.http_port=t.worker_http_port
                    AND w.admission_domain_id=? AND w.incarnation_id=?
                FOR SHARE OF t,a,w
                """)) {
            select.setObject(1, issuanceEventId);
            select.setBytes(2, seal.toByteArray());
            select.setString(3, workerId);
            select.setString(4, worker.getAdmissionDomainId());
            select.setString(5, worker.getIncarnationId());
            try (var rows = select.executeQuery()) {
                if (!rows.next()) throw stale();
            }
        }
    }

    private static TableControlException stale() {
        return TableControlException.staleWrite(
                "Compaction task differs from its original maintenance or Worker issuance");
    }
}
