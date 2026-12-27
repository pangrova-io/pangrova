package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.TableFreeTaskApproval;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.transport.http.tls.PemMutualTls;

import java.io.IOException;
import java.nio.file.Files;
import java.security.GeneralSecurityException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.function.Function;

/** Issue a short-lived selection only for a retained read on the original Coordinator. */
record CoordinatorReadTaskApproval(CoordinatorTaskTracker tasks, Function<String, QueryStateMachine> states) {
    ByteString issue(CoordinatorMetaRuntime runtime, SubmitTaskRequest request, TaskAdmissionSealRequest seal,
            WorkerInfo worker) {
        runtime.requireLive();
        var state = states.apply(seal.getAttempt().getQueryOrJobId());
        var admission = MetaTableFreeReadTask.requireOriginal(state, tasks, request, seal);
        String commitment = state.journalAcceptanceSha256(admission);
        var limit = Instant.ofEpochMilli(Math.min(seal.getDeadlineEpochMs(), Instant.now().plusSeconds(5)
                .toEpochMilli()));
        var original = state.journalGrant();
        var current = runtime.currentReadOwner(original.executionId(), limit);
        var expires = approvalExpiry(original, current, limit);
        var enrollment = runtime.readCoordinatorEnrollment(expires);
        var settings = runtime.settings();
        var subject = request.taskRequest().getSecurity();
        try (var input = Files.newInputStream(settings.certificateChain())) {
            var leaf = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
            var digest = ByteString.copyFrom(Sha256Digests.sha256().digest(leaf.getEncoded()));
            if (!digest.equals(enrollment.getCertificateSha256())) {
                throw new IllegalStateException("Read approval requires the enrolled Coordinator certificate");
            }
            var approval = TableFreeTaskApproval.sign(runtime.rootRoute(), seal, subject.getTenantId(),
                    subject.getPrincipal(), commitment, worker.workerId(), enrollment.getEnrollmentRevision(),
                    expires, leaf, PemMutualTls.privateKey(settings.privateKey()));
            runtime.requireLive();
            if (!state.journalAcceptanceSha256(admission).equals(commitment)
                    || !Instant.now().isBefore(expires)) {
                throw new IllegalStateException("Original read admission expired during selection");
            }
            return approval;
        } catch (IOException | GeneralSecurityException failure) {
            throw new IllegalStateException("Cannot load the enrolled Coordinator signing identity", failure);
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
