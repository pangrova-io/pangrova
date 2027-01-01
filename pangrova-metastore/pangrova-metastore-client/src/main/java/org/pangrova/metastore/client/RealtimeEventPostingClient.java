package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority.TerminalReceipt;
import org.pangrova.protocol.catalog.RealtimeEventStageAuthority.Slot;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts.PublicationStage;
import org.pangrova.protocol.meta.v1.ReadRealtimeEventPublicationRequest;
import org.pangrova.protocol.meta.v1.ReadRealtimeEventPublicationResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RealtimeEventPublicationObservation;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.v2.LanceRealtimeEventPublishRequest;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** A successful stage acknowledgement never grants permission to publish a shard. */
@Internal
public final class RealtimeEventPostingClient {
    private static final int LIMIT = 2 * 1024 * 1024;
    private static final int MAX_ID = 1024;
    private static final int START = 6;
    private static final int FINISH = 7;
    private static final String ERROR = "Invalid original event publication";
    private final Channel channel;
    private final ReadRoute route;

    RealtimeEventPostingClient(Channel channel, ReadRoute route) {
        this.channel = channel;
        this.route = route;
    }

    public record Call(SourceCoordinatorActor actor, Instant deadline, MetaCallDeadline workflow) {}

    public RealtimeEventPublicationObservation read(Call call, ReadRealtimeEventPublicationRequest selection) {
        if (!selection.getOriginalEventStep().isEmpty()) throw invalid(ERROR);
        var row = selected(call, selection);
        if (row.getSeal().isEmpty() == selection.hasClaim() || row.getStore().isBlank()
                || !row.hasTransaction() || row.getTransaction().getObjectKey().isBlank()
                || row.getTransaction().getVersionId().isBlank() || row.getTransaction().getSizeBytes() <= 0
                || row.getTransaction().getSha256().size() != 32
                || !selection.hasClaim() && row.getStagesCount() != 0 || !row.getCurrentEventStep().isEmpty()) {
            throw invalid(ERROR);
        }
        return row;
    }

    void requireCurrentStep(Call call, ReadRealtimeEventPublicationRequest selection) {
        if (selection.getOriginalEventStep().isEmpty() || selection.hasClaim()
                || !selected(call, selection).getCurrentEventStep().equals(selection.getOriginalEventStep())) {
            throw invalid("Realtime command does not identify the current admitted step");
        }
    }

    private RealtimeEventPublicationObservation selected(Call call, ReadRealtimeEventPublicationRequest selection) {
        var request = selection.toBuilder().setRoute(route).setCoordinatorId(call.actor().coordinatorId())
                .setIncarnation(call.actor().coordinatorIncarnation())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(call.deadline())).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadRealtimeEventPublicationMethod(),
                ReadRealtimeEventPublicationResponse.parser(), LIMIT);
        call.workflow().limit(call.deadline());
        var response = MetaClient.unary(channel, method, request, LIMIT, call.workflow());
        if (response.hasUnavailable()) {
            throw new IllegalStateException("Event publication refused "
                    + SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var row = response.getObservation();
        if (!response.hasObservation() || !row.getSelection().equals(request)) {
            throw invalid(ERROR);
        }
        var observed = ReadObservationChecks.requireReadCut(route, row.getSelection().getRoute(),
                row.getApplied(), row.getObservedAt(), call.deadline());
        call.workflow().limit(ReadObservationChecks.requireExpiry(observed, row.getObservationExpiresAt(),
                call.deadline(), ERROR));
        return row;
    }

    public static ByteString template(RealtimeEventPublicationObservation row, PublicationStage stage) {
        var revision = stage.revision();
        var target = new ExactObjectRevision.Target(revision.provider(), revision.scopeSha256(),
                revision.objectKey(), revision.sizeBytes());
        var fingerprint = Sha256Digests.sha256Hex(row.getSeal().toByteArray());
        var slot = new Slot(RealtimeEventSlotClient.id(fingerprint, stage.original()), stage.original(), target);
        return ByteString.copyFrom(RealtimeEventSlotClient.template(slot));
    }

    /** Retain the exact Native request before executing it, then join only its original result. */
    public void post(Call call, RealtimeEventPublicationObservation row, PublicationStage stage,
            LanceRealtimeEventPublishRequest request, Optional<TerminalReceipt> terminal) {
        var worker = request.getTargetWorker();
        var template = template(row, stage);
        var matching = row.getStagesList().stream().filter(s -> s.getTemplateSha256().equals(template)).toList();
        var requestHash = Sha256Digests.sha256().digest(request.toByteArray());
        var claim = row.getSelection().getClaim();
        if (!request.getStage().equals(stage.wire()) || !request.getExecutionId().equals(claim.getExecutionId())
                || !request.getCommitFingerprint().equals(claim.getCommitFingerprint())
                || request.getRetainedWriterEpoch() != 0 || request.getRetainedShardVersion() != 0
                || matching.size() != 1 || matching.get(0).hasTerminal()
                || !matching.get(0).getPendingRequestSha256().equals(terminal.isPresent()
                        ? ByteString.copyFrom(requestHash) : ByteString.EMPTY)
                || !matching.get(0).getVersionId().equals(stage.revision().versionId())) throw invalid(ERROR);
        var body = encode(out -> {
            call.actor().write(out);
            out.write(Sha256Digests.sha256().digest(row.getSeal().toByteArray()));
            template.writeTo(out);
            out.writeByte(terminal.isPresent() ? FINISH : START);
            text(out, request.getTargetWorkerId(), MAX_ID);
            text(out, worker.getAdmissionDomainId(), MAX_ID);
            text(out, worker.getIncarnationId(), MAX_ID);
            out.write(requestHash);
            request.getCommitFingerprint().writeTo(out);
            out.write(Sha256Digests.sha256().digest(stage.encoded()));
            out.writeLong(request.getDeadlineEpochMs());
            if (terminal.isPresent()) {
                var receipt = terminal.orElseThrow();
                var observation = receipt.observation();
                if (!observation.workerId().equals(request.getTargetWorkerId())
                        || !observation.workerAdmissionDomain().equals(worker.getAdmissionDomainId())
                        || !observation.workerIncarnation().equals(worker.getIncarnationId())
                        || !observation.nativeRequestSha256().equals(HexFormat.of().formatHex(requestHash))) {
                    throw invalid(ERROR);
                }
                out.writeLong(receipt.shardVersion());
                out.writeLong(receipt.writerEpoch());
                out.writeLong(observation.insertedRows());
            }
        });
        new RealtimeEventSlotClient(channel, route).posting(body, call.deadline(), call.workflow(), terminal.isEmpty());
    }

    /** Bind all terminal receipts to the original journal proposal before consuming the stream offset. */
    public void commit(Call call, RealtimeEventPublicationObservation row, WriteQualityRules.Permit permit,
            ManagedIcebergCatalogIntentCodec.StreamCommit stream,
            java.util.function.Consumer<SourcePublicationIntentCodec.EncodedIntent> persist) {
        var original = permit.original();
        var claim = row.getSelection().getClaim();
        if (!row.getSelection().hasClaim() || row.getSeal().isEmpty()
                || !claim.getExecutionId().equals(original.owner().anchor().executionId())
                || !claim.getCommitFingerprint().equals(ByteString.copyFrom(
                        HexFormat.of().parseHex(original.commitFingerprint())))
                || stream.maintenanceTerm() != row.getTerm() || permit.proof().isPresent()) {
            throw invalid(ERROR);
        }
        var seal = Sha256Digests.sha256().digest(row.getSeal().toByteArray());
        var terminals = terminalDigest(row, seal, claim.getCommitFingerprint());
        var body = encode(out -> {
            call.actor().write(out);
            out.write(seal);
            out.write(terminals);
            out.writeByte(8);
            QualityRuleIntentCodec.writeScope(out, original.owner(), original.acceptanceSha256(), original.scope());
            out.writeLong(original.catalogRevision());
            out.writeLong(original.expectedHeadRevision());
            claim.getCommitFingerprint().writeTo(out);
            out.writeLong(permit.ruleRevision());
            out.writeLong(stream.streamEpoch());
            out.writeLong(stream.maintenanceTerm());
            SourceCatalogIntentCodec.frame(out, stream.transcript().toByteArray());
        });
        persist.accept(RealtimeEventSlotClient.proposal(body, call.deadline()));
        new RealtimeEventSlotClient(channel, route).posting(body, call.deadline(), call.workflow(), false);
    }

    static byte[] terminalDigest(RealtimeEventPublicationObservation row, byte[] seal, ByteString fingerprint) {
        var digest = Sha256Digests.sha256();
        digest.update("PANGROVA-META-EVENT-TERMINALS-V17\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        digest.update(seal);
        digest.update(fingerprint.toByteArray());
        var sorted = new java.util.TreeMap<ByteString, org.pangrova.protocol.meta.v1.RealtimePublicationStage.Terminal>(
                ByteString.unsignedLexicographicalComparator());
        for (var stage : row.getStagesList()) {
            var receipt = stage.getTerminal();
            if (!stage.hasTerminal() || !stage.getPendingRequestSha256().isEmpty()
                    || stage.getTemplateSha256().size() != 32 || receipt.getStageSha256().size() != 32
                    || receipt.getRequestSha256().size() != 32 || receipt.getVersion() <= 0
                    || receipt.getEpoch() <= 0 || receipt.getInserted() < 0
                    || sorted.put(stage.getTemplateSha256(), receipt) != null) throw invalid(ERROR);
        }
        sorted.forEach((template, receipt) -> {
            digest.update(template.toByteArray());
            digest.update(receipt.getStageSha256().toByteArray());
            digest.update(receipt.getRequestSha256().toByteArray());
            digest.update(java.nio.ByteBuffer.allocate(3 * Long.BYTES).putLong(receipt.getVersion())
                    .putLong(receipt.getEpoch()).putLong(receipt.getInserted()).array());
        });
        return digest.digest();
    }
}
