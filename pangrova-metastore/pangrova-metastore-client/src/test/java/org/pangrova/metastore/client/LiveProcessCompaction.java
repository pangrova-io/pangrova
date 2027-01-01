package org.pangrova.metastore.client;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadTaskWindowRequest;
import org.pangrova.protocol.meta.v1.ReadTaskWindowResponse;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowServiceGrpc;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.UUID;

/** Export one settled Meta page, preserving each dispatched task, Worker report and physical drain separately. */
record LiveProcessCompaction(MetaClient client, MetaClient taskWindow, MetaRoute source, MetaRoute execution,
        DataOutputStream replies) {
    void page(DataInputStream request) throws IOException {
        var key = new CompactionPageClient.Key(UUID.fromString(request.readUTF()), UUID.fromString(request.readUTF()),
                request.readLong(), request.readLong());
        var pages = client.compactionPage(source);
        var limit = Duration.ofSeconds(30);
        var end = MetaCallDeadline.absoluteAfter(limit);
        var workflow = MetaCallDeadline.start(end, limit);
        var page = pages.page(key, end, workflow).orElseThrow();
        var expected = page.settlement().orElseThrow();
        var settlement = Sha256Digests.sha256();
        var hex = HexFormat.of();
        settlement.update(hex.parseHex(page.original().contentSha256()));
        replies.writeUTF(page.plan());
        replies.writeUTF(page.cursor());
        replies.writeUTF(page.next().orElse(""));
        reference(page.original().revision(), page.original().contentSha256());
        replies.writeInt(page.attempts().size());
        var route = MetaWireCodec.encodeRoute(execution);
        var method = MetaWireCodec.boundedResponse(TaskWindowServiceGrpc.getReadTaskWindowMethod(),
                ReadTaskWindowResponse.parser(), 64 * 1024);
        for (int i = 0; i < page.attempts().size(); i++) {
            var group = new CompactionWindow(key.table(), key.run(), key.epoch(), key.ordinal(), key.ordinal() + i);
            var attempt = page.attempts().get(i);
            var stage = pages.stage(key, group.groupOrdinal(), attempt, end, workflow).orElseThrow();
            var selection = TaskWindowMutationRequest.newBuilder().setRoute(route).setExecutionId(key.run().toString())
                    .setWindowId(group.id()).setWindowAttemptNumber(1).build();
            var read = ReadTaskWindowRequest.newBuilder().setRoute(route).setExecutionId(selection.getExecutionId())
                    .setWindowId(group.id()).setWindowAttemptNumber(1)
                    .setAbsoluteDeadline(MetaWireCodec.encodeInstant(end)).build();
            var answer = MetaClient.unary(taskWindow.channel(), method, read, 16 * 1024, workflow);
            if (!answer.hasObservation()) throw new IOException("Missing compaction dispatch");
            var view = answer.getObservation();
            MetaWireCodec.requireLog(view.getApplied());
            if (Long.compareUnsigned(view.getApplied().getIndex(), execution.directoryRevision()) < 0) {
                throw new IOException("Regressed compaction observation");
            }
            var observed = ExecutionOwnerClient.requireObserved(view.getObservedAt(), read.getAbsoluteDeadline());
            var result = CompactionWindow.select(selection, view, "compact-" + attempt, observed, false);
            if (!result.drained() || result.output().isEmpty()) throw new IOException("Unconfirmed compaction release");
            var bound = result.dispatch();
            var output = result.output().orElseThrow();
            replies.writeUTF(attempt.toString());
            replies.writeUTF(page.inventories().get(i));
            replies.writeUTF(bound.worker().getWorkerId());
            replies.writeUTF(bound.worker().getHost());
            replies.writeInt(bound.worker().getHttpPort());
            replies.writeUTF(hex.formatHex(bound.checksum().toByteArray()));
            bound.owner().writeDelimitedTo(replies);
            replies.writeUTF(hex.formatHex(bound.workerSha256().toByteArray()));
            replies.writeUTF(hex.formatHex(bound.attemptId().toByteArray()));
            replies.writeLong(bound.expiry().toEpochMilli());
            reference(bound.roster(), bound.rosterSha256());
            reference(stage.original().revision(), stage.original().contentSha256());
            reference(output.revision(), output.sha256());
            settlement.update(hex.parseHex(stage.original().contentSha256()));
        }
        workflow.requireLive();
        if (!expected.equals(hex.formatHex(settlement.digest()))) throw new IOException("Settlement digest changed");
        replies.writeUTF(expected);
    }

    private void reference(ExactObjectRevision object, String digest) throws IOException {
        replies.writeUTF(object.scopeSha256());
        replies.writeUTF(object.objectKey());
        replies.writeUTF(object.versionId());
        replies.writeLong(object.sizeBytes());
        replies.writeUTF(digest);
    }
}
