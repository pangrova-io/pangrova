package org.pangrova.server.worker.bootstrap;

import com.google.protobuf.CodedOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient;
import org.pangrova.metastore.client.TransferObject;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.OriginalArrowInputReceiptCodec;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.write.NativeWriteMetadataReceipts;
import org.pangrova.server.bootstrap.OriginalSourceFrameObjects;
import org.pangrova.server.bootstrap.WorkerMetaSession;
import org.pangrova.worker.file.ObjectStoreAccessorFactory;

/** A retained released Native report. Only its originally enrolled Worker can enter the metadata terminal. */
final class WorkerOriginalSourceTerminal implements Runnable {
    private final WorkerMetaSession membership;
    private final ObjectLocation location;
    private final TaskAdmissionSealRequest seal;
    private final long sequence;
    private final String workerId;
    private final byte[] issued;
    private final byte[] report;
    private final byte[] winner;
    private SourcePublicationAuthorityClient originalRoute;
    private TransferObject verified;
    private WorkerLease originalLease;
    private boolean committed;

    WorkerOriginalSourceTerminal(WorkerMetaSession membership, ObjectLocation location, TaskRequest issued,
            TaskStatusReport report) {
        if (!issued.getExecutionOptions().getWrite().getOutputBinding().getLance().hasOriginalInputTask()
                || !issued.getAttempt().equals(report.reportedAttempt()) || report.reportSequence() <= 0
                || !"FINISHED".equals(report.state()) || !"WRITE".equals(report.taskType()) || report.writeResult() == null
                || report.terminalEvidence() == null || !report.writeResult().commitFragments().isEmpty()) {
            throw new IllegalArgumentException("Missing original Worker terminal");
        }
        this.membership = membership;
        this.location = location;
        this.workerId = report.workerId();
        this.sequence = report.reportSequence();
        this.winner = report.writeResult().commitMetadata();
        NativeWriteMetadataReceipts.require(issued, report.canonicalStatus(), winner);
        OriginalArrowInputReceiptCodec.require(issued, winner);
        this.report = report.terminalEvidence().bytes().toByteArray();
        this.seal = CanonicalTaskAdmissionSeals.create(issued);
        if (this.report.length == 0 || this.report.length > 64 * 1024 || winner.length > 4 * 1024 * 1024
                || (long) issued.getSerializedSize() + this.report.length + winner.length >= 8 * 1024 * 1024) {
            throw new IllegalArgumentException("Original Worker evidence bounds");
        }
        this.issued = new byte[issued.getSerializedSize()];
        var coded = CodedOutputStream.newInstance(this.issued);
        coded.useDeterministicSerialization();
        try { issued.writeTo(coded); coded.checkNoSpaceLeft(); }
        catch (IOException failure) { throw new UncheckedIOException(failure); }
    }

    @Override
    public synchronized void run() {
        if (committed) return;
        var deadline = Instant.ofEpochMilli(seal.getDeadlineEpochMs());
        var workflow = MetaCallDeadline.start(deadline, WorkerMetaMembership.CALL_CAP);
        var attempt = seal.getAttempt();
        if (verified == null) {
            var lease = membership.currentReadyLease();
            var identity = lease.getFence().getIdentity();
            if (!identity.getWorkerId().equals(workerId)
                    || !identity.getIncarnationId().equals(attempt.getWorkerExecutionIdentity().getIncarnationId())
                    || !identity.getAdmissionDomainId().equals(attempt.getWorkerExecutionIdentity().getAdmissionDomainId())) {
                throw new IllegalStateException("Original Worker incarnation changed");
            }
            var selected = membership.selectOriginalTerminal(seal);
            if (!Sha256Digests.equalSha256(OriginalSourceFrameObjects.policySha256(location),
                    HexFormat.of().formatHex(selected.originalFramePolicy().toByteArray()))) {
                throw new IllegalStateException("Local provider differs from this original source's signed Winner frame policy");
            }
            var route = membership.terminalClient(selected);
            Runnable live = () -> { selected.requireFresh(); workflow.requireLive(); membership.requireSameMembership(lease); };
            live.run();
            try (var stores = ObjectStoreAccessorFactory.discover()) {
                var frame = OriginalSourceFrameObjects.upload(winner, attempt.getQueryOrJobId(), attempt.getTaskId(),
                        OriginalSourceFrameObjects.Role.WINNER, location, stores.accessor(location.profile()), live,
                        Duration.ofNanos(workflow.remainingNanos()));
                // Retain the exact provider revision before the Raft call. A lost reply may only replay that original.
                originalLease = lease;
                originalRoute = route;
                verified = frame;
            } catch (IOException failure) {
                throw new UncheckedIOException("Original winner frame could not be verified", failure);
            }
        }
        membership.requireSameMembership(originalLease);
        var result = originalRoute.finishOriginalTask(attempt.getQueryOrJobId(), attempt.getTaskId(), sequence,
                issued, report, winner, verified, deadline, workflow);
        if (!(result instanceof SourcePublicationAuthorityClient.TaskRegistered)) {
            throw new IllegalStateException("Original Worker terminal receipt unavailable");
        }
        committed = true;
    }
}
