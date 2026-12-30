package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;
import org.pangrova.protocol.meta.v1.RootQueryJournalProviderPolicy;
import org.pangrova.protocol.meta.v1.ShuffleRecoveryEvidence;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;

/** Creates a signed SQL admission and reserves a capability-free intent. Cannot create Worker issuance. */
record LiveShuffleJournal(Path directory, RootQueryJournalProviderPolicy policy, MetaRoute source,
        MetaRoute execution, MetaRoute custody, MetaClient coordinator, CoordinatorMembershipSession membership,
        MetaClient issuer, MetaClient provider, MetaClient standby, long standbyEnrollment) {
    private ShuffleProofClient proof(MetaClient caller, ExecutionAnchor anchor, long enrollment) {
        var budget = Duration.ofSeconds(10);
        var deadline = MetaCallDeadline.absoluteAfter(budget);
        return new ShuffleProofClient(caller.channel(), MetaWireCodec.encodeRoute(custody),
                MetaWireCodec.encodeRoute(execution), anchor, enrollment, deadline,
                MetaCallDeadline.start(deadline, budget));
    }

    void start(String query) throws IOException {
        var grant = LiveQueryJournal.startShuffle(directory, policy, source, execution, coordinator, membership,
                issuer, provider, query);
        var selected = proof(coordinator, grant.anchor(), grant.enrollmentRevision());
        if (!selected.empty() || selected.recovering()) throw new IOException("Unexpected previous Shuffle evidence");
        selected.publish(ShuffleRecoveryEvidence.newBuilder()
                .setCheckpoint(ByteString.copyFromUtf8(selected.event().toString())).build());
    }

    void reserve(PersistedExecutionOwnership selected, byte[] encoded) throws IOException {
        var value = selected.getAnchor();
        var grant = new ExecutionAnchor(value.getExecutionId(), value.getOwnerId(), value.getOwnerIncarnation(),
                value.getFencingToken(), MetaWireCodec.decodeInstant(value.getAcquiredAt()),
                MetaWireCodec.decodeInstant(value.getExpiresAt()));
        var client = proof(standby, grant, standbyEnrollment);
        var saved = client.evidence();
        var request = ShuffleRecoveryEvidence.parseFrom(encoded);
        if (!client.recovering() || client.empty() || !saved.getResultIntent().isEmpty()
                || !saved.getAdaptiveIntent().isEmpty() || request.getTasksCount() != 0
                || request.getAllocationsCount() != 0 || !request.getCheckpoint().isEmpty()
                || request.getAdaptiveIntent().isEmpty() == request.getResultIntent().isEmpty()) {
            throw new IOException("Expected only an unissued intent under the live replacement");
        }
        client.publish(saved.toBuilder().mergeFrom(request).build());
    }
}
