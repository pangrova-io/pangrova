package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.file.importing.RetainedStageFileIssuer;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Applied;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.StageImportAuthorityClient.Issuance;
import org.pangrova.metastore.client.StageImportAuthorityClient.ReadAction;
import org.pangrova.metastore.client.StageImportAuthorityClient.Reader;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.RetainedStageFileWindow;

import java.time.Duration;

/** The FILE reader uses independent reverse control, never a SQL output task registration. */
record MetaStageReaderJournal(CoordinatorMetaRuntime runtime)
        implements RetainedStageFileIssuer.Journal, RetainedStageFileRuns.Journal {
    @Override
    public void issue(RetainedStageFileIssuer.Issued issued, int copyTlsPort, String inventorySha256) {
        var event = issued.event();
        var task = event.issuance();
        var assignment = issued.assignment();
        var window = assignment.window(event.context().eventId());
        var worker = WorkerExecutionIdentity.from(assignment.seal().getAttempt().getWorkerExecutionIdentity());
        if (task.drainIdentity() == null
                || !java.util.Arrays.equals(task.admissionSeal(), assignment.seal().toByteArray())
                || !window.admissionSha256().equals(task.drainIdentity().attemptSha256())) {
            throw new IllegalArgumentException("Stage FILE issuance differs from its admission");
        }
        append(event.workerId(), worker, window, ReadAction.ISSUE, new Issuance(event.context().timestampMs(),
                task.workerHost(), task.workerHttpPort(), copyTlsPort, inventorySha256,
                assignment.seal().toByteString()));
    }

    @Override
    public void claim(IssuedCompactionStages.Peer peer, RetainedStageFileWindow window) {
        append(peer.id(), peer.identity(), window, ReadAction.CLAIM, null);
    }

    @Override
    public void stopBeforeGrant(IssuedCompactionStages.Peer peer, RetainedStageFileWindow window) {
        append(peer.id(), peer.identity(), window, ReadAction.STOP_BEFORE_GRANT, null);
    }

    @Override
    public void close(IssuedCompactionStages.Peer peer, RetainedStageFileWindow window) {
        append(peer.id(), peer.identity(), window, ReadAction.CLOSE, null);
    }

    private void append(String worker, WorkerExecutionIdentity original, RetainedStageFileWindow window,
            ReadAction action, Issuance evidence) {
        var reader = new Reader(window.issuance(), window.admissionSha256(), window.offset(), window.bytes(),
                worker, original.admissionDomainId(), original.incarnationId());
        var budget = Duration.ofSeconds(10);
        var end = MetaCallDeadline.absoluteAfter(budget);
        var workflow = MetaCallDeadline.start(end, budget);
        requireLease(action, workflow);
        var actor = runtime.sourceActor(end);
        var files = runtime.fileRegistryAuthority();
        requireLease(action, workflow);
        var result = files.stageImports().reader(actor, reader, action, evidence, end, workflow);
        if (!(result instanceof Applied<Long>)) {
            throw new IllegalStateException("Original Stage FILE transition refused");
        }
    }

    private void requireLease(ReadAction action, MetaCallDeadline workflow) {
        switch (action) {
            case CLOSE, STOP_BEFORE_GRANT -> runtime.requireExistingExecutionLease(workflow);
            case ISSUE, CLAIM -> runtime.requireConfirmedReady(workflow);
        }
    }
}
