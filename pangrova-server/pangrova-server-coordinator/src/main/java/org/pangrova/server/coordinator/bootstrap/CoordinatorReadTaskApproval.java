package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.ReadTaskApproval;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.ReadTaskWindow;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.transport.http.tls.PemMutualTls;

import java.io.IOException;
import java.nio.file.Files;
import java.security.GeneralSecurityException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.function.Function;
import java.util.regex.Pattern;

/** Issue a short-lived selection for one retained read or managed INSERT on its original Coordinator. */
record CoordinatorReadTaskApproval(CoordinatorTaskTracker tasks, NativeWriteCommitTracker writes,
        Function<String, QueryStateMachine> states, CoordinatorReadTaskWindows windows) {
    private static final Pattern COUNT = Pattern.compile(
            "SELECT +COUNT *\\( *\\* *\\) +FROM +([a-z_][a-z_0-9]*\\.[a-z_][a-z_0-9]*\\.[a-z_][a-z_0-9]*)",
            Pattern.CASE_INSENSITIVE);

    boolean managedInsert(TaskRequest task) {
        return task.getTaskKind() == TaskKind.TASK_KIND_WRITE && writes.managedInserts().isPresent();
    }

    static boolean paimonInsert(TaskRequest task) {
        return task.getTaskKind() == TaskKind.TASK_KIND_WRITE
                && "paimon".equals(task.getExecutionOptions().getWrite().getOutputBinding()
                        .getConnector().getCatalog().getConnectorProvider());
    }

    /** Reconstruct the same original SDK inventory used by dispatch, never the incoming event's projection. */
    TaskStateEvent issuance(SubmitTaskRequest request, WorkerInfo worker) {
        var task = request.taskRequest();
        if (!paimonInsert(task)) return tasks.issuanceFact(request, worker);
        var query = task.getAttempt().getQueryOrJobId();
        var selected = MetaPaimonInsert.accepted(writes, query, writes.peekWriteState(query));
        return tasks.issuanceFact(request, worker, selected.allocation(task));
    }

    void reserve(CoordinatorMetaRuntime runtime, SubmitTaskRequest request, TaskAdmissionSealRequest seal,
            WorkerInfo worker, TaskStateEvent event) {
        var limit = Instant.ofEpochMilli(Math.min(seal.getDeadlineEpochMs(), Instant.now().plusSeconds(5)
                .toEpochMilli()));
        var workflow = MetaCallDeadline.start(limit, Duration.ofSeconds(5));
        runtime.requireConfirmedReady(workflow);
        var state = states.apply(seal.getAttempt().getQueryOrJobId());
        var embedding = MetaEmbeddingTask.select(runtime, worker, request.taskRequest(), limit, workflow);
        var chosen = select(state, request, seal, worker, embedding);
        var source = chosen.source();
        String commitment = chosen.commitment();
        var original = state.journalGrant();
        var current = runtime.currentReadOwner(original.executionId(), limit, workflow);
        var expires = approvalExpiry(original, current, limit);
        workflow.limit(expires);
        var recovery = runtime.executionOwner(CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS).taskWindows();
        recovery.requireUnopened(original.executionId(), source.id(), 1, expires);
        runtime.requireConfirmedReady(workflow);
        var enrollment = runtime.readCoordinatorEnrollment(expires);
        var settings = runtime.settings();
        var subject = request.taskRequest().getSecurity();
        try (var input = Files.newInputStream(settings.certificateChain())) {
            var leaf = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
            var digest = ByteString.copyFrom(Sha256Digests.sha256().digest(leaf.getEncoded()));
            if (!digest.equals(enrollment.getCertificateSha256())) {
                throw new IllegalStateException("Task approval requires the enrolled Coordinator certificate");
            }
            var approval = ReadTaskApproval.sign(chosen.selection(), runtime.rootRoute(), seal,
                    new SourceIssuerIntentCodec.Owner(subject.getTenantId(), subject.getPrincipal()),
                    commitment, worker.workerId(), enrollment.getEnrollmentRevision(),
                    expires, leaf, PemMutualTls.privateKey(settings.privateKey()));
            runtime.requireConfirmedReady(workflow);
            if (!Instant.now().isBefore(expires) || !chosen.same(select(state, request, seal, worker, embedding))) {
                throw new IllegalStateException("Original task admission expired during selection");
            }
            var expiry = approvalExpiry(original, current, Instant.ofEpochMilli(seal.getDeadlineEpochMs()));
            var permit = new CoordinatorReadTaskWindows.Permit(approval, event, workflow, expires, () -> {
                runtime.requireConfirmedReady(workflow);
                if (!Instant.now().isBefore(expires) || states.apply(event.queryId()) != state
                        || !chosen.same(select(state, request, seal, worker, embedding))) {
                    throw new IllegalStateException("Lost original task acceptance before send");
                }
            });
            windows.reserve(runtime, recovery, source, seal, subject.getTenantId(), expiry, permit);
        } catch (IOException | GeneralSecurityException failure) {
            throw new IllegalStateException("Cannot prepare original Coordinator task approval", failure);
        }
    }

    private record Selection(String commitment, ByteString selection, ReadTaskWindow.Source source) {
        boolean same(Selection other) {
            return commitment.equals(other.commitment) && selection.equals(other.selection)
                    && source.id().equals(other.source.id());
        }
    }

    private Selection select(QueryStateMachine state, SubmitTaskRequest request, TaskAdmissionSealRequest seal,
            WorkerInfo worker, ByteString embedding) {
        var task = request.taskRequest();
        if (managedInsert(task)) return insert(state, request, seal);
        if (!embedding.isEmpty()) {
            var event = MetaReadAdmission.require(state, tasks, request);
            MetaEmbeddingTask.requireOriginal(event.sql(), task, seal);
            return new Selection(state.journalAcceptanceSha256(event), embedding, ReadTaskWindow.Source.EMBEDDING);
        }
        if (task.getSplitsCount() == 0) {
            var admission = MetaTableFreeReadTask.requireOriginal(state, tasks, request, seal);
            return new Selection(state.journalAcceptanceSha256(admission), ByteString.EMPTY,
                    ReadTaskWindow.Source.TABLE_FREE);
        }
        if (state.requireSelectedReadPlan() instanceof MetaExternalLanceEvidence registered) {
            var admission = MetaReadAdmission.require(state, tasks, request);
            return new Selection(state.journalAcceptanceSha256(admission),
                    registered.approve(task, seal, worker), ReadTaskWindow.Source.externalLance(task));
        }
        var evidence = MetaIcebergReadEvidence.require(state);
        var target = evidence.target();
        var digest = Sha256Digests.sha256().digest(task.getSubstraitPlan().toByteArray());
        if (!HexFormat.of().formatHex(digest).equals(evidence.planSha256())
                || task.getSplitsCount() != 1 || !task.getSplits(0).equals(evidence.split())
                || !CanonicalTaskAdmissionSeals.create(task).equals(seal)) {
            throw new IllegalStateException("Lost the original Iceberg query, split or plan");
        }
        if (evidence.quality().isPresent()) {
            MetaReadAdmission.requireIssued(state, tasks, request);
            var quality = evidence.quality().orElseThrow();
            if (!MetaQualityRead.current(state, states).orElseThrow().equals(quality.selection())) {
                throw new SecurityException("Changed manual quality owner");
            }
            return new Selection(quality.child().acceptanceSha256(),
                    ReadTaskApproval.quality(target, evidence.input(), task, quality.child(),
                            quality.purpose(), quality.expressionSha256()),
                    ReadTaskWindow.Source.quality(evidence.split(), quality.purpose()));
        }
        var admission = MetaReadAdmission.require(state, tasks, request);
        var count = COUNT.matcher(admission.sql());
        if (!count.matches() || !count.group(1).equalsIgnoreCase(evidence.split().getSourceId())) {
            throw new IllegalStateException("Lost the original Iceberg COUNT");
        }
        return new Selection(state.journalAcceptanceSha256(admission),
                ReadTaskApproval.iceberg(target, evidence.input(), task),
                ReadTaskWindow.Source.iceberg(evidence.split()));
    }

    private Selection insert(QueryStateMachine state, SubmitTaskRequest request, TaskAdmissionSealRequest seal) {
        var event = MetaReadAdmission.requireIssued(state, tasks, request);
        var task = request.taskRequest();
        if (!CanonicalTaskAdmissionSeals.create(task).equals(seal)) {
            throw new SecurityException("Changed managed INSERT task");
        }
        if (paimonInsert(task)) {
            return paimon(state, task, event);
        }
        if (task.getSplitsCount() > 0) return materialization(state, task, event);
        var selected = MetaManagedInsert.requireOriginal(writes, event.queryId());
        var grant = task.getResourceGrant();
        if (grant.getSpillBytes() <= 0 || grant.getObjectStoreWriteBytes() <= 0
                || grant.getObjectStoreReadBytes() <= Math.multiplyExact(2L, selected.input().metadata().sizeBytes())) {
            throw new IllegalStateException("Managed INSERT lacks an exact spool and storage verification budget");
        }
        var admission = selected.admission();
        var binding = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
        var commitment = state.journalAcceptanceSha256(event);
        requireInsertAcceptance(event, state.journalGrant(), binding, selected.target(),
                admission.scopedRequestFingerprint(), commitment);
        return new Selection(commitment, ReadTaskApproval.insert(selected.target(), selected.input(), task,
                selected.writeOutputSha256(), selected.authorizationSha256()), ReadTaskWindow.Source.icebergInsert());
    }

    private Selection materialization(QueryStateMachine state, TaskRequest task, QueryStateEvent event) {
        var write = writes.peekWriteState(event.queryId());
        if (write == null || write.copyFile() != null || write.cdcSource() != null
                || !"INSERT".equals(write.allocationIntent().sqlWriteMode())) {
            throw new SecurityException("Missing materialization writer");
        }
        var session = writes.requireAdmission(event.queryId(), write);
        var intent = CoordinatorMetaSqlSessionAdmission.requireRefresh(session);
        var refresh = (org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh) intent.operation();
        if (!(writes.managedApproval(event.queryId(), write) instanceof MetaManagedInsert.RefreshSelected approval)) {
            throw new SecurityException("Missing original refresh approval");
        }
        var evidence = MetaIcebergReadEvidence.require(state);
        var grant = task.getResourceGrant();
        if (grant.getSpillBytes() <= 0 || grant.getObjectStoreWriteBytes() <= 0
                || grant.getObjectStoreReadBytes() <= Math.addExact(refresh.metadata().revision().sizeBytes(),
                        evidence.input().metadata().sizeBytes())
                || !approval.receipt().equals(write.authorizationReceipt()) || approval.snapshotId() != -1
                || !refresh.prepared().tableUuid().toString().equals(approval.tableUuid())
                || !evidence.session().equals(java.util.Optional.of(session.state().selection()))
                || evidence.quality().isPresent() || task.getSplitsCount() != 1
                || !task.getSplits(0).equals(evidence.split())
                || !Sha256Digests.sha256Hex(task.getSubstraitPlan().toByteArray()).equals(evidence.planSha256())) {
            throw new SecurityException("Changed materialization input or output");
        }
        var commitment = state.journalAcceptanceSha256(event);
        var binding = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(session);
        requireInsertAcceptance(event, state.journalGrant(), binding, evidence.target(),
                session.scopedRequestFingerprint(), commitment);
        var output = Sha256Digests.sha256Hex(write.writeOutputBinding());
        String authorization = org.pangrova.coordinator.query.task.write.ManagedInsertAuthority
                .authorizationSha256(approval.receipt());
        return new Selection(commitment, ReadTaskApproval.materialization(evidence.target(), evidence.input(), task,
                intent, output, authorization), ReadTaskWindow.Source.materialization(evidence.split()));
    }

    private Selection paimon(QueryStateMachine state, TaskRequest task, QueryStateEvent event) {
        var grant = task.getResourceGrant();
        if (grant.getSpillBytes() <= 0 || grant.getObjectStoreWriteBytes() <= 0) {
            throw new SecurityException("Paimon INSERT requires a bounded spool and storage grant");
        }
        var query = event.queryId();
        var pending = writes.peekWriteState(query);
        var selected = MetaPaimonInsert.accepted(writes, query, pending);
        var admission = selected.admission();
        var row = selected.parent();
        var binding = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
        var commitment = state.journalAcceptanceSha256(event);
        requireInsertAcceptance(event, state.journalGrant(), binding, row.tenant(), row.actor(),
                admission.scopedRequestFingerprint(), commitment);
        selected.allocation(task);
        var scope = org.pangrova.coordinator.query.task.write.ManagedInsertAuthority
                .authorizationSha256(selected.receipt());
        return new Selection(commitment, ReadTaskApproval.paimonInsert(row, task,
                Sha256Digests.sha256Hex(pending.writeOutputBinding()), scope), ReadTaskWindow.Source.paimonInsert());
    }

    static void requireInsertAcceptance(QueryStateEvent event, ExecutionAnchor grant,
            MetaQueryJournalPublisher.InitialQueryEvent binding, IcebergInputReader.Target target,
            String scopedFingerprint, String commitment) {
        requireInsertAcceptance(event, grant, binding, target.tenant(), target.principal(), scopedFingerprint,
                commitment);
    }

    private static void requireInsertAcceptance(QueryStateEvent event, ExecutionAnchor grant,
            MetaQueryJournalPublisher.InitialQueryEvent binding, String tenant, String principal,
            String scopedFingerprint, String commitment) {
        if (event.acceptance() == null || !event.acceptance().requestFingerprint().equals(scopedFingerprint)
                || !event.acceptance().principal().equals(principal)
                || !binding.subject().tenant().equals(tenant)
                || !binding.subject().principal().equals(principal)
                || !binding.owner().anchor().equals(grant) || !grant.executionId().equals(event.queryId())
                || !binding.eventId().equals(event.context().eventId())
                || binding.timestampMillis() != event.context().timestampMs()
                || !binding.acceptanceSha256().equals(commitment)) {
            throw new SecurityException("Managed INSERT differs from the accepted SQL session and execution owner");
        }
    }

    static Instant approvalExpiry(ExecutionAnchor original, ExecutionAnchor current, Instant limit) {
        var expires = Instant.ofEpochMilli(Math.min(current.expiresAt().toEpochMilli(), limit.toEpochMilli()));
        if (!original.executionId().equals(current.executionId()) || !original.ownerId().equals(current.ownerId())
                || !original.ownerIncarnation().equals(current.ownerIncarnation())
                || original.fencingToken() != current.fencingToken()
                || !original.acquiredAt().equals(current.acquiredAt()) || !Instant.now().isBefore(expires)) {
            throw new IllegalStateException("Read execution ownership expired or changed");
        }
        return expires;
    }
}
