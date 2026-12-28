package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.ReadTaskApproval;
import org.pangrova.metastore.client.ReadTaskWindow;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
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

/** Issue a short-lived selection only for a retained read on the original Coordinator. */
record CoordinatorReadTaskApproval(CoordinatorTaskTracker tasks, Function<String, QueryStateMachine> states,
        CoordinatorReadTaskWindows windows) {
    private static final Pattern COUNT = Pattern.compile(
            "SELECT +COUNT *\\( *\\* *\\) +FROM +([a-z_][a-z_0-9]*\\.[a-z_][a-z_0-9]*\\.[a-z_][a-z_0-9]*)",
            Pattern.CASE_INSENSITIVE);

    ByteString issue(CoordinatorMetaRuntime runtime, SubmitTaskRequest request, TaskAdmissionSealRequest seal,
            WorkerInfo worker) {
        var limit = Instant.ofEpochMilli(Math.min(seal.getDeadlineEpochMs(), Instant.now().plusSeconds(5)
                .toEpochMilli()));
        var workflow = MetaCallDeadline.start(limit, Duration.ofSeconds(5));
        runtime.requireConfirmedReady(workflow);
        var state = states.apply(seal.getAttempt().getQueryOrJobId());
        boolean managed = request.taskRequest().getSplitsCount() != 0;
        var admission = managed ? MetaReadAdmission.require(state, tasks, request)
                : MetaTableFreeReadTask.requireOriginal(state, tasks, request, seal);
        var selected = managed ? requireIceberg(state, request, seal, admission.sql()) : ByteString.EMPTY;
        var source = managed ? ReadTaskWindow.Source.iceberg(request.taskRequest().getSplits(0))
                : ReadTaskWindow.Source.TABLE_FREE;
        String commitment = state.journalAcceptanceSha256(admission);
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
                throw new IllegalStateException("Read approval requires the enrolled Coordinator certificate");
            }
            var approval = ReadTaskApproval.sign(selected, runtime.rootRoute(), seal,
                    subject.getTenantId(),
                    subject.getPrincipal(), commitment, worker.workerId(), enrollment.getEnrollmentRevision(),
                    expires, leaf, PemMutualTls.privateKey(settings.privateKey()));
            runtime.requireConfirmedReady(workflow);
            if (!state.journalAcceptanceSha256(admission).equals(commitment)
                    || !Instant.now().isBefore(expires)) {
                throw new IllegalStateException("Original read admission expired during selection");
            }
            var expiry = approvalExpiry(original, current, Instant.ofEpochMilli(seal.getDeadlineEpochMs()));
            windows.issue(runtime, recovery, source, seal, subject.getTenantId(), expiry, expires, workflow);
            runtime.requireConfirmedReady(workflow);
            var originalEvent = managed ? MetaReadAdmission.require(state, tasks, request)
                    : MetaTableFreeReadTask.requireOriginal(state, tasks, request, seal);
            if (!state.journalAcceptanceSha256(originalEvent).equals(commitment)
                    || managed && !selected.equals(requireIceberg(state, request, seal, originalEvent.sql()))) {
                throw new IllegalStateException("Lost original read acceptance before send");
            }
            return approval;
        } catch (IOException | GeneralSecurityException failure) {
            throw new IllegalStateException("Cannot prepare original Coordinator read approval", failure);
        }
    }

    private static ByteString requireIceberg(QueryStateMachine state, SubmitTaskRequest request,
            TaskAdmissionSealRequest seal, String sql) {
        var evidence = MetaIcebergReadEvidence.require(state);
        var target = evidence.target();
        var task = request.taskRequest();
        var count = COUNT.matcher(sql);
        var digest = Sha256Digests.sha256().digest(task.getSubstraitPlan().toByteArray());
        if (!count.matches() || !count.group(1).equalsIgnoreCase(evidence.split().getSourceId())
                || !HexFormat.of().formatHex(digest).equals(evidence.planSha256())
                || task.getSplitsCount() != 1 || !task.getSplits(0).equals(evidence.split())
                || !CanonicalTaskAdmissionSeals.create(task).equals(seal)) {
            throw new IllegalStateException("Lost the original Iceberg query, split or plan");
        }
        return ReadTaskApproval.iceberg(target, evidence.input(), task);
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
