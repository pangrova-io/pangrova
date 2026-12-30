package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.SourceIdentity;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence.Observation;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence.Observed;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence.Verified;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceIntentKind;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Initializes an empty event table using independently admitted preparation and observation. */
@Internal
public final class RealtimeEventPublicationClient {
    private static final int MAX_TEXT = 1024;
    private static final byte[] STATEMENT = ascii("PANGROVA-META-EVENT-CREATE-V17\0");
    private static final byte[] OPERATION = ascii("PANGROVA-META-EVENT-STEP-V17\0");
    private final Channel channel;
    private final ReadRoute route;

    RealtimeEventPublicationClient(Channel channel, ReadRoute route) {
        this.channel = channel;
        this.route = route;
    }

    /** Identity signed by the statement issuer before any Worker dispatch. */
    public record Original(DdlOwner owner, String acceptance, long revision, String schema, String table,
            String release, PrepareRealtimeEventInitializationRequest preparation) {
        public Original {
            var anchor = owner.anchor();
            var lease = preparation.getExecutionOwner();
            if (revision <= 0 || !anchor.executionId().equals(preparation.getExecutionId())
                    || !anchor.ownerId().equals(lease.getOwnerId())
                    || !anchor.ownerIncarnation().equals(lease.getOwnerIncarnation())
                    || anchor.fencingToken() != lease.getFencingToken()) {
                throw invalid("Event initialization belongs to another execution");
            }
        }

        public String statementSha256() {
            return HexFormat.of().formatHex(hash(STATEMENT, encode(this::write)));
        }

        private void write(DataOutputStream out) throws IOException {
            var pair = RealtimeEventInitializationEvidence.emptyCreate(preparation);
            var base = preparation.getSource().getAcceptedSnapshot();
            var catalog = preparation.getCatalog();
            var identity = new SourceIdentity(base.getTenantId(), catalog.getCatalogName(), schema, table,
                    base.getTableId(), base.getDatasetUri(), catalog.getCatalogIncarnationId(),
                    base.getTableGeneration(), catalog.getCatalogRevision(),
                    HexFormat.of().formatHex(base.getExactRevisionScopeSha256().toByteArray()));
            SourceCatalogIntentCodec.writeOwner(out, owner);
            out.write(digestBytes(acceptance));
            out.writeLong(revision);
            text(out, preparation.getSecurity().getPrincipal(), MAX_TEXT);
            SourcePublicationIntentCodec.writeSourceIdentity(out, identity);
            base.getPhysicalSchemaSha256().getDigest().writeTo(out);
            writePair(out, base.getMembershipId(), pair);
            out.write(digestBytes(release));
            issuer(out, preparation.getTargetWorkerId(), preparation.getTargetWorker(),
                    Sha256Digests.sha256().digest(preparation.toByteArray()));
        }
    }

    public void prepare(Original original, Instant deadline, MetaCallDeadline workflow) {
        var operation = mutation(encode(out -> {
            original.write(out);
            out.writeByte(1);
        }), deadline);
        SourceEffectPermit.enter(operation, SourceAuthorityEntered.Kind.EVENT_PUBLICATION, deadline, workflow);
    }

    public void observe(Original original, Observation observation, Instant deadline, MetaCallDeadline workflow) {
        var operation = mutation(encode(out -> {
            original.write(out);
            out.writeByte(2);
            observation(out, original, observation);
        }), deadline);
        SourceEffectPermit.enter(operation, SourceAuthorityEntered.Kind.EVENT_PUBLICATION, deadline, workflow);
    }

    public void adopt(Original original, Observation observation, Observed result,
            Instant deadline, MetaCallDeadline workflow) {
        result.requireOriginal(observation);
        var operation = mutation(encode(out -> {
            original.write(out);
            out.writeByte(3);
            observation(out, original, observation);
            text(out, result.eventStoreIncarnation(), MAX_TEXT);
            out.write(result.digest());
        }), deadline);
        if (!operation.mutate(deadline, workflow)) {
            throw new IllegalStateException("Original event initialization remains unconfirmed");
        }
    }

    private SourceMutationCall<Boolean> mutation(byte[] body, Instant deadline) {
        var operation = ByteString.copyFrom(hash(OPERATION, body));
        var command = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_EVENT_PUBLICATION_VALUE, operation, body, deadline);
        var request = SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                .setEventPublication(command.envelope()).build();
        return new SourceMutationCall<>(channel, request, receipt -> {
            SourceAuthorityChecks.requireReceipt(request, receipt);
            if (!operation.equals(receipt.getEventPublicationSha256())) {
                throw invalid("Event receipt differs from the original step");
            }
            return true;
        }, reason -> {
            throw new IllegalStateException("Event initialization refused " + reason);
        }, false);
    }

    private static void observation(DataOutputStream out, Original original, Observation value) throws IOException {
        var wire = value.request();
        if (!wire.getPreparation().equals(original.preparation())
                || !wire.getExecutionOwner().equals(original.preparation().getExecutionOwner())
                || wire.getControlEpoch() != original.preparation().getControlEpoch()) {
            throw invalid("Event observation differs from the admitted preparation");
        }
        issuer(out, wire.getTargetWorkerId(), wire.getTargetWorker(), value.digest());
        wire.getJoinedResponseSha256().getDigest().writeTo(out);
        writePair(out, wire.getPreparation().getSource().getIntent().getPublicationIntentId(), value.outputs());
    }

    private static void writePair(DataOutputStream out, String membership, Verified pair) throws IOException {
        out.write(digestBytes(membership));
        new TransferObject(pair.manifest().revision(), pair.manifest().sha256()).encodeTo(out);
        new TransferObject(pair.transaction().revision(), pair.transaction().sha256()).encodeTo(out);
    }

    private static void issuer(DataOutputStream out, String id, WorkerExecutionIdentity worker, byte[] request)
            throws IOException {
        text(out, id, MAX_TEXT);
        text(out, worker.getAdmissionDomainId(), MAX_TEXT);
        text(out, worker.getIncarnationId(), MAX_TEXT);
        out.write(request);
    }
}
