package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionReplaceExpired;
import org.pangrova.protocol.meta.v1.ExecutionYieldOwner;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.OptionalLong;
import java.util.UUID;

/** An isolated process suite borrows an expired terminal Stage parent, never a live writer or a SQL child. */
record LivePublishedStage(MetaClient client, MetaRoute route, ExecutionOwnerClient owners,
        StageImportAuthorityClient stages, SourceCoordinatorActor actor) {
    private static final Duration LEASE = Duration.ofMinutes(2);

    void observe(DataInputStream in, DataOutputStream out, Instant end, MetaCallDeadline workflow) throws IOException {
        var id = UUID.fromString(in.readUTF());
        var tenant = in.readUTF();
        var principal = in.readUTF();
        var execution = "stage-import:" + id;
        var query = stages.find(id, tenant, principal, end, workflow);
        if (!(query instanceof FileRegistryAuthorityClient.Found<StageImportAuthorityClient.Stored> found)
                || found.value().cancelRequested() || found.value().publication().child() == null
                || !found.value().publication().child().getPublished() || found.value().discovered().size() != 1) {
            throw new IOException("No authorized published single-source Stage");
        }
        var state = owners.read(execution, end);
        if (!state.hasObservation() || !state.getObservation().hasOwner()
                || state.getObservation().getOwner().getRetired()) {
            throw new IOException("Original Stage parent is not recoverable");
        }
        if (client.readCurrentExecutionAnchor(route, execution, end, OptionalLong.empty()).isPresent()) {
            out.writeBoolean(false);
            return;
        }
        var replace = request(execution).setReplaceExpired(ExecutionReplaceExpired.newBuilder()
                .setExpected(expected(state.getObservation().getOwner())).setLeaseMillis(LEASE.toMillis()));
        var result = owners.begin(replace.build(), end).submit();
        if (!result.hasReceipt() || !result.getReceipt().hasAnchor()) throw new IOException("Stage lease CAS rejected");
        var held = result.getReceipt().getAnchor();
        try {
            var owner = new StageImportAuthorityClient.Owner(actor.coordinatorId(), actor.coordinatorIncarnation(),
                    held.getAnchor().getFencingToken());
            var current = stages.owned(id, actor, owner, end, workflow);
            if (!(current instanceof FileRegistryAuthorityClient.Found<StageImportAuthorityClient.Stored> owned)) {
                throw new IOException("Original Stage owner unavailable");
            }
            var row = owned.value();
            var child = row.publication().child();
            if (!row.original().equals(found.value().original()) || row.sealedAt() == null
                    || row.discovered().size() != 1 || child == null || !child.getPublished()
                    || !child.hasWriteState() || child.getWriteState() != 2 || row.aborted() || row.cancelRequested()
                    || row.openTask() != null || row.publication().transfer() != null
                    || row.publication().originalFrozenRead().isEmpty() || child.getOriginalNativeClaim().isEmpty()
                    || child.getCommitFingerprint().size() != 32 || child.getSnapshotManifestSha256().size() != 32) {
                throw new IOException("Original Stage has no verified Native publication");
            }
            var page = stages.exact(id, actor, owner, row, 0, null, end, workflow);
            if (!(page instanceof FileRegistryAuthorityClient.Found<ByteString> exact)) {
                throw new IOException("Exact Stage reservation unavailable");
            }
            var head = row.discovered().get(0);
            workflow.requireLive();
            out.writeBoolean(true);
            out.writeLong(held.getAnchor().getFencingToken());
            bytes(out, row.original());
            out.writeLong(row.sealedAt().getEpochSecond()); out.writeInt(row.sealedAt().getNano());
            out.writeUTF(head.version()); out.writeUTF(head.etag()); out.writeLong(head.size());
            bytes(out, child.toByteString()); bytes(out, exact.value());
            bytes(out, row.publication().frozen()); bytes(out, row.publication().originalFrozenRead());
            out.flush();
            if (!in.readBoolean()) throw new IOException("Stage lease handoff interrupted");
            var fresh = Instant.now().plusSeconds(5);
            var live = client.readCurrentExecutionAnchor(route, execution, fresh, OptionalLong.empty());
            if (live.isEmpty() || live.orElseThrow().fencingToken() != held.getAnchor().getFencingToken()) {
                throw new IOException("Stage observation lost its original live parent");
            }
        } finally {
            var release = request(execution).setYieldOwner(ExecutionYieldOwner.newBuilder().setExpected(expected(held)));
            var yielded = owners.begin(release.build(), Instant.now().plusSeconds(5)).submit();
            if (!yielded.hasReceipt() || client.readCurrentExecutionAnchor(route, execution, Instant.now().plusSeconds(5),
                    OptionalLong.of(yielded.getReceipt().getAppliedRevision())).isPresent()) {
                throw new IOException("Stage observer did not yield its exact lease");
            }
        }
        out.writeBoolean(true);
    }

    private static void bytes(DataOutputStream out, ByteString data) throws IOException {
        out.writeInt(data.size()); data.writeTo(out);
    }

    private static ExecutionOwnerMutationRequest.Builder request(String id) {
        return ExecutionOwnerMutationRequest.newBuilder().setExecutionId(id)
                .setOperationId(SourceFileRegistryIntentCodec.newOperationId());
    }

    private static ExecutionExpectedOwner expected(PersistedExecutionOwnership state) {
        var a = state.getAnchor();
        return ExecutionExpectedOwner.newBuilder().setOwnerId(a.getOwnerId())
                .setOwnerIncarnation(a.getOwnerIncarnation()).setFencingToken(a.getFencingToken())
                .setVersion(state.getVersion()).build();
    }
}
