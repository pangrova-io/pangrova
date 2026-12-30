package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Issued;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Output;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Recorded;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Slot;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects;
import org.pangrova.protocol.catalog.LanceOrdinaryPublicationInvocation;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.catalog.enums.LanceOrdinaryFileRole;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.meta.v1.LanceOrdinarySlotObservation;
import org.pangrova.protocol.meta.v1.ReadLanceOrdinarySlotRequest;
import org.pangrova.protocol.meta.v1.ReadLanceOrdinarySlotResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One immutable ordinary file per original allocation index, with a single non-replayable PUT entry. */
@Internal
public final class LanceOrdinarySlotClient {
    private static final int MAX_FRAME = 64 * 1024;
    private static final int MAX_ROSTER = 2 * 1024 * 1024;
    private static final long MAX_FILE = 64L * 1024 * 1024;
    private static final int MAX_TEXT = 1024;
    private static final int RESERVE = 1;
    private static final int START = 2;
    private static final int ACK = 3;
    private static final int VERIFY = 4;
    private static final String ERROR = "Invalid original Lance slot";
    private static final byte[] SLOT = ascii("PANGROVA-META-LANCE-ORDINARY-SLOT-V17\0");
    private static final byte[] OPERATION = ascii("PANGROVA-META-LANCE-ORDINARY-EFFECT-V17\0");
    private final Channel channel;
    private final ReadRoute route;

    LanceOrdinarySlotClient(Channel channel, ReadRoute route) {
        this.channel = channel;
        this.route = route;
    }

    /** The original authenticated attempt, including the physical key and closed extent. */
    public record Call(SourceCoordinatorActor actor, String task, String domain, String incarnation, Slot slot,
                       Instant deadline, MetaCallDeadline workflow) {
        public Call {
            var template = template(task, domain, incarnation, slot.output(), slot.target());
            if (!slot.id().equals(id(slot.ownerFingerprint(), template))) throw invalid(ERROR);
        }
    }

    private static final int VERSION_MASK = 15;
    private static final int VARIANT_MASK = 63;

    private static UUID id(String fingerprint, byte[] template) {
        var identity = Sha256Digests.sha256();
        identity.update(SLOT);
        identity.update(digestBytes(fingerprint));
        var bytes = identity.digest(template);
        bytes[6] = (byte) ((bytes[6] & VERSION_MASK) | 64);
        bytes[8] = (byte) ((bytes[8] & VARIANT_MASK) | 128);
        var buffer = ByteBuffer.wrap(bytes);
        return new UUID(buffer.getLong(), buffer.getLong());
    }

    /** The original Worker and target remain part of the proof after the task expires. */
    public static Slot slot(String fingerprint, String task, String domain, String incarnation, Output output,
            ExactObjectRevision.Target target) {
        var template = template(task, domain, incarnation, output, target);
        return new Slot(id(fingerprint, template), fingerprint, output, target);
    }

    private static int index(Output output) {
        return output.role() == LanceOrdinaryFileRole.DATA ? output.ordinal() + 1 : 0;
    }

    private static byte[] template(String task, String domain, String incarnation, Output output,
            ExactObjectRevision.Target target) {
        return Sha256Digests.sha256().digest(encode(out -> {
            text(out, task, MAX_TEXT);
            text(out, domain, MAX_TEXT);
            text(out, incarnation, MAX_TEXT);
            writeOutput(out, output, target);
        }));
    }

    private static void writeOutput(DataOutputStream out, Output output, ExactObjectRevision.Target target)
            throws IOException {
        out.writeInt(index(output));
        out.writeBoolean(output.role() == LanceOrdinaryFileRole.EMPTY_TRANSACTION);
        out.write(new TransferTarget(target, output.sha256()).canonicalBytes(MAX_FILE));
    }

    /** The task window commits this allocation without retaining any native handle or provider credentials. */
    static byte[] allocation(Issued issued, String scope) {
        var source = issued.source();
        var inventory = issued.inventory();
        if (!"INSERT".equals(issued.writeMode()) || !"lance".equals(inventory.provider())) throw invalid(ERROR);
        var original = issued.baseManifest();
        if (original.isPresent() != (source.version() > 0)
                || original.isPresent() && !scope.equals(original.orElseThrow().revision().scopeSha256())) {
            throw invalid(ERROR);
        }
        return encode(out -> {
            text(out, inventory.tenantId(), MAX_TEXT);
            text(out, inventory.catalogName(), MAX_TEXT);
            text(out, source.key().table().schema(), MAX_TEXT);
            text(out, source.key().table().table(), MAX_TEXT);
            text(out, source.tableId(), MAX_TEXT);
            text(out, source.datasetUri(), MAX_TEXT);
            text(out, inventory.catalogIncarnation(), MAX_TEXT);
            out.writeLong(source.generation());
            out.writeLong(inventory.catalogRevision());
            out.write(digestBytes(scope));
            text(out, issued.principal(), MAX_TEXT);
            text(out, inventory.writeId(), MAX_TEXT);
            out.writeLong(source.revision());
            out.write(source.schemaSha256());
            out.write(digestBytes(issued.authorizationSha256()));
            out.write(digestBytes(issued.sourceSha256()));
            out.writeLong(source.version());
            if (original.isPresent()) {
                var parent = original.orElseThrow();
                ImmutableRootRefCodec.writeObject(out, new ObjectRef(parent.revision(), parent.sha256()));
            }
            out.writeInt(inventory.locations().size());
            out.writeLong(issued.maximumFileBytes());
            out.writeLong(inventory.ordinaryTransaction().maximumBytes());
            frame(out, issued.seal());
        });
    }

    /** Bind a closed output to exactly one physical ordinal. */
    public void reserve(Call call, Issued original) {
        var slot = call.slot();
        var output = slot.output();
        if (!original.fingerprint().equals(slot.ownerFingerprint()) || !original.taskId().equals(call.task())
                || !original.workerDomain().equals(call.domain())
                || !original.workerIncarnation().equals(call.incarnation())
                || !slot.target().matchesUri(java.net.URI.create(original.objectUri(output)))
                || slot.target().sizeBytes() > original.maximumBytes(output.role())) throw invalid(ERROR);
        mutate(call, encode(out -> {
            header(out, call, RESERVE);
            out.write(allocation(original, slot.target().scopeSha256()));
            writeOutput(out, output, slot.target());
        }), RESERVE, null);
    }

    public void start(Call call) {
        mutate(call, encode(out -> header(out, call, START)), START, null);
    }

    public void acknowledge(Call call, ExactObjectRevision revision) {
        mutate(call, evidence(call, revision, Optional.empty()), ACK, revision);
    }

    public void verify(Call call, ExactObjectRevision revision, String observed) {
        if (!call.slot().output().sha256().equals(observed)) throw invalid(ERROR);
        mutate(call, evidence(call, revision, Optional.of(observed)), VERIFY, revision);
    }

    private static byte[] evidence(Call call, ExactObjectRevision revision, Optional<String> observed) {
        if (!call.slot().target().acknowledged(revision.versionId()).equals(revision)) throw invalid(ERROR);
        return encode(out -> {
            header(out, call, observed.isPresent() ? VERIFY : ACK);
            ImmutableRootRefCodec.writeObject(out, new ObjectRef(revision, call.slot().output().sha256()));
            if (observed.isPresent()) out.write(digestBytes(observed.orElseThrow()));
        });
    }

    private static void header(DataOutputStream out, Call call, int action) throws IOException {
        call.actor().write(out);
        var slot = call.slot();
        out.write(digestBytes(slot.ownerFingerprint()));
        out.writeInt(index(slot.output()));
        out.write(template(call.task(), call.domain(), call.incarnation(), slot.output(), slot.target()));
        out.writeByte(action);
    }

    /** The original SDK invocation can be sent only on receipt of a fresh entry authority. */
    public void issue(WriteQualityRules.Permit permit, LanceOrdinaryPublicationInvocation original,
            List<String> winnerSealSha256, String workerId, WorkerExecutionIdentity worker,
            SourceCatalogDeployment deployment, Instant deadline, MetaCallDeadline workflow,
            String nextPayloadSha256) {
        new LancePublicationTransfer(this, permit, original, null, winnerSealSha256, workerId, worker,
                deployment, deadline, workflow, nextPayloadSha256).issue();
    }

    public LanceOrdinaryFinalObjects.Session finalObjects(WriteQualityRules.Permit permit,
            LanceOrdinaryPublicationInvocation original, LanceOrdinaryFinalObjects.Candidate candidate,
            List<String> winnerSealSha256, String workerId, WorkerExecutionIdentity worker,
            SourceCatalogDeployment deployment, Instant deadline, MetaCallDeadline workflow,
            String nextPayloadSha256) {
        return new LancePublicationTransfer(this, permit, original, candidate, winnerSealSha256,
                workerId, worker, deployment, deadline, workflow, nextPayloadSha256);
    }

    public CommittedWrite publication(LanceOrdinaryFinalObjects.Session sealed,
            Consumer<EncodedIntent> beforeCommit) {
        if (!(sealed instanceof LancePublicationTransfer transfer)) throw invalid(ERROR);
        return transfer.publish(this, beforeCommit);
    }

    static byte[] operation(byte[] body) {
        return hash(OPERATION, body);
    }

    void submit(byte[] body, Instant deadline, MetaCallDeadline workflow, boolean external,
            Consumer<EncodedIntent> beforeCommit) {
        var command = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_LANCE_ORDINARY_SLOT_VALUE,
                ByteString.copyFrom(operation(body)), body, deadline);
        var request = SourceAuthorityChecks.original(route, command.operationId(), command.intentSha256(), deadline)
                .setLanceOrdinarySlot(command.envelope()).build();
        var mutation = new SourceMutationCall<Boolean>(channel, request, receipt -> checked(request, receipt),
                reason -> { throw new IllegalStateException("Lance publication refused " + reason); }, false);
        if (beforeCommit != null) beforeCommit.accept(command);
        if (external) {
            SourceEffectPermit.enter(mutation, SourceAuthorityEntered.Kind.LANCE_ORDINARY_SLOT, deadline, workflow);
        } else if (!mutation.mutate(deadline, workflow)) {
            throw new IllegalStateException("Ordinary publication remains unconfirmed");
        }
    }

    private SourceAuthorityMutationRequest request(byte[] body, Instant deadline) {
        var operation = ByteString.copyFrom(operation(body));
        var command = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_LANCE_ORDINARY_SLOT_VALUE, operation, body, deadline);
        return SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                .setLanceOrdinarySlot(command.envelope()).build();
    }

    private void mutate(Call call, byte[] body, int action, ExactObjectRevision version) {
        var request = request(body, call.deadline());
        var mutation = new SourceMutationCall<Boolean>(channel, request, receipt -> checked(request, receipt),
                reason -> {
                    if (reason == Reason.CONFLICT && action != START) {
                        // A later HTTP callback has a different RPC deadline. Confirm only the same
                        // immutable target and terminal version, never retry the provider operation.
                        var current = retained(call);
                        if (action == RESERVE || current.revision().filter(version::equals).isPresent()
                                && (action == ACK || current.state() == CatalogWriteObjectState.VERIFIED)) {
                            return true;
                        }
                    }
                    throw new IllegalStateException("Ordinary slot refused " + reason);
                }, false);
        if (action == START) {
            SourceEffectPermit.enter(mutation, SourceAuthorityEntered.Kind.LANCE_ORDINARY_SLOT,
                    call.deadline(), call.workflow());
        } else if (!mutation.mutate(call.deadline(), call.workflow())) {
            throw new IllegalStateException("Ordinary custody remains unconfirmed");
        }
    }

    private static boolean checked(SourceAuthorityMutationRequest request, SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        if (!request.getOperationId().equals(receipt.getLanceOrdinarySlotSha256())) throw invalid(ERROR);
        return true;
    }

    /** Read the existing slot without issuing a new permission. */
    public Recorded retained(Call call) {
        var row = lookup(call, false);
        if (row.getDataCount() != 0) throw invalid(ERROR);
        return recorded(call, row);
    }

    private LanceOrdinarySlotObservation lookup(Call call, boolean includeData) {
        int max = includeData ? MAX_ROSTER : MAX_FRAME;
        var request = ReadLanceOrdinarySlotRequest.newBuilder().setRoute(route)
                .setCoordinatorId(call.actor().coordinatorId()).setIncarnation(call.actor().coordinatorIncarnation())
                .setSealSha256(ByteString.copyFrom(digestBytes(call.slot().ownerFingerprint())))
                .setAllocationIndex(index(call.slot().output())).setIncludeData(includeData)
                .setTemplateSha256(ByteString.copyFrom(template(call.task(), call.domain(), call.incarnation(),
                        call.slot().output(), call.slot().target())))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(call.deadline())).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceOrdinarySlotMethod(),
                ReadLanceOrdinarySlotResponse.parser(), max);
        call.workflow().limit(call.deadline());
        var response = MetaClient.unary(channel, method, request, max, call.workflow());
        if (response.hasUnavailable()) {
            throw new IllegalStateException("Ordinary slot observation refused "
                    + SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var row = response.getObservation();
        var id = call.slot().id();
        var expected = ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits());
        if (!response.hasObservation() || !row.getSelection().equals(request)
                || !Arrays.equals(row.getReservation().toByteArray(), expected.array())) throw invalid(ERROR);
        var observed = ReadObservationChecks.requireReadCut(route, row.getSelection().getRoute(),
                row.getApplied(), row.getObservedAt(), call.deadline());
        call.workflow().limit(ReadObservationChecks.requireExpiry(observed, row.getObservationExpiresAt(),
                call.deadline(), ERROR));
        return row;
    }

    private static Recorded recorded(Call call, LanceOrdinarySlotObservation row) {
        var revision = row.hasVersionId()
                ? Optional.of(call.slot().target().acknowledged(row.getVersionId()))
                : Optional.<ExactObjectRevision>empty();
        return new Recorded(call.slot(), CatalogWriteObjectState.valueOf(row.getPhase().name()), revision);
    }

    /** A closed transaction alone determines the length of the original verified DATA prefix. */
    public List<ExactReceipt> verifiedData(SourceCoordinatorActor actor, Issued issued, ExactReceipt transaction,
            boolean empty, Instant deadline, MetaCallDeadline workflow) {
        var revision = transaction.revision();
        var role = empty ? LanceOrdinaryFileRole.EMPTY_TRANSACTION : LanceOrdinaryFileRole.TRANSACTION;
        var output = new Output(role, revision.sizeBytes(), transaction.sha256());
        if (!transaction.uri().equals(issued.objectUri(output))
                || !revision.matchesLocation(transaction.uri(), revision.sizeBytes())) throw invalid(ERROR);
        var target = new ExactObjectRevision.Target(revision.provider(), revision.scopeSha256(),
                revision.objectKey(), revision.sizeBytes());
        var original = slot(issued.fingerprint(), issued.taskId(), issued.workerDomain(), issued.workerIncarnation(),
                output, target);
        var call = new Call(actor, issued.taskId(), issued.workerDomain(), issued.workerIncarnation(), original,
                deadline, workflow);
        var row = lookup(call, true);
        var closed = recorded(call, row);
        if (closed.state() != CatalogWriteObjectState.VERIFIED || !closed.revision().orElseThrow().equals(revision)
                || empty != row.getDataList().isEmpty()
                || row.getDataCount() > issued.inventory().locations().size()) throw invalid(ERROR);
        var data = new java.util.ArrayList<ExactReceipt>(row.getDataCount());
        for (var item : row.getDataList()) {
            var uri = issued.inventory().locations().get(data.size());
            var exact = new ExactObjectRevision(revision.provider(), revision.scopeSha256(),
                    item.getObjectKey(), item.getVersionId(), item.getSizeBytes());
            var digest = SourceAuthorityChecks.copyDigest(item.getSha256().toByteArray(), "Lance DATA");
            if (!exact.matchesLocation(uri, item.getSizeBytes()) || item.getSizeBytes() > issued.maximumFileBytes()) {
                throw invalid(ERROR);
            }
            data.add(new ExactReceipt(uri, exact, HexFormat.of().formatHex(digest)));
        }
        return List.copyOf(data);
    }
}
