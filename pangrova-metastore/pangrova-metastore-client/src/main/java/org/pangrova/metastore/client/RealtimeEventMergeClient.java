package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.RealtimeEventPostingClient.Call;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.SourceIdentity;
import org.pangrova.protocol.catalog.NativeRealtimeMergeCodec;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority.Selection;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority.Stage;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority.Command;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority.Generation;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority.Reply;
import org.pangrova.protocol.catalog.SourceMutationOutput;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;
import org.pangrova.protocol.meta.v1.ReadRealtimeEventPublicationRequest;
import org.pangrova.protocol.meta.v1.RealtimeEventPublicationObservation;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Binds one retained source and one original commit to the admitted Dataset operation. */
@Internal
public final class RealtimeEventMergeClient {
    private static final HexFormat HEX = HexFormat.of();
    private static final String ERROR = "Foreign event history or merge operation";
    private final RealtimeEventPublicationClient publication;
    private final RealtimeEventPostingClient posting;

    RealtimeEventMergeClient(RealtimeEventPublicationClient publication, RealtimeEventPostingClient posting) {
        this.publication = publication;
        this.posting = posting;
    }

    public record Original(DdlOwner owner, String acceptance, long revision, String principal, Selection selection,
                           UUID checkpoint, long ordinal) {
        public Original {
            if (revision <= 0 || ordinal <= 0 || !selection.checkpoint().equals("stream:" + checkpoint)
                    || selection.dataset().isEmpty()) throw invalid(ERROR);
        }

        private void write(DataOutputStream out) throws IOException {
            var base = selection.base();
            var table = selection.key().table();
            var deploy = base.deployment();
            var source = new SourceIdentity(base.tenant(), deploy.catalog(), table.schema(), table.table(),
                    base.tableId(), base.datasetUri(), deploy.incarnation(), base.generation(), deploy.revision(),
                    base.exactRevisionScopeSha256());
            SourceCatalogIntentCodec.writeOwner(out, owner);
            out.write(digestBytes(acceptance));
            out.writeLong(revision);
            text(out, principal, 1024);
            SourcePublicationIntentCodec.writeSourceIdentity(out, source);
            out.write(digestBytes(base.membershipId()));
            out.write(base.manifestSha256());
            out.writeLong(checkpoint.getMostSignificantBits());
            out.writeLong(checkpoint.getLeastSignificantBits());
            out.writeLong(ordinal);
            out.write(digestBytes(selection.commitFingerprint()));
            text(out, selection.owner().id(), 1024);
            var dataset = selection.dataset().orElseThrow();
            text(out, dataset.tenant(), 1024);
            text(out, dataset.catalog(), 1024);
            text(out, dataset.schema(), 1024);
            text(out, dataset.name(), 1024);
            out.writeLong(dataset.version());
            out.write(dataset.manifestSha256().map(SourceCatalogIntentCodec::digestBytes).orElseGet(() -> new byte[32]));
            out.write(base.schemaSha256());
            text(out, selection.stream(), 1024);
            text(out, selection.source().provider(), 1024);
            text(out, selection.source().incarnation(), 1024);
        }

        private ReadRealtimeEventPublicationRequest request(byte[] body) {
            var source = selection.base();
            var table = selection.key().table();
            return ReadRealtimeEventPublicationRequest.newBuilder()
                    .setPrincipal(principal).setTenant(source.tenant()).setCatalog(source.deployment().catalog())
                    .setSchema(table.schema()).setTable(table.table()).setTableId(source.tableId())
                    .setCatalogRevision(source.deployment().revision())
                    .setCatalogIncarnation(source.deployment().incarnation())
                    .setOriginalEventStep(ByteString.copyFrom(body)).build();
        }
    }

    public record Held(RealtimeEventPublicationObservation head, Stage stage, String executionId, ByteString declaration) {}

    public Held read(Call call, Original original) {
        var selected = posting.selected(call, original.request(encode(out -> {
            out.writeShort(0);
            out.writeByte(4);
            original.write(out);
        })));
        var input = selected.getCurrentEventStep().asReadOnlyByteBuffer();
        if (input.getShort() != 0 || input.get() != 4) throw invalid(ERROR);
        var declaration = ByteString.copyFrom(frame(input));
        var wire = RealtimeEventStageReceipts.decode(frame(input));
        var fragment = RealtimeEventStageReceipts.fragment(wire);
        var base = original.selection().base();
        var storage = new ExactObjectRevision(StorageType.S3, base.exactRevisionScopeSha256(),
                string(input), string(input), input.getLong());
        long budget = input.getLong();
        var shard = new byte[16];
        input.get(shard);
        long version = input.getLong();
        long epoch = input.getLong();
        var digest = new byte[32];
        input.get(digest);
        if (input.getLong() != fragment.rows() || input.hasRemaining()
                || !storage.matchesLocation(base.datasetUri() + "/" + fragment.relativePath(), storage.sizeBytes())
                || !fragment.sourceProvider().equals(original.selection().source().provider())
                || !fragment.sourceIncarnation().equals(original.selection().source().incarnation())
                || !HEX.formatHex(shard).equals(fragment.shardHex())) throw invalid(ERROR);
        var stage = new Stage(HEX.formatHex(digest), fragment.contentSha256(), selected.getStore(),
                fragment.shardHex(), version, epoch, fragment.topic(), fragment.partition(), fragment.firstOffset(),
                fragment.lastOffsetExclusive(), fragment.rows(), storage, budget);
        return new Held(selected, stage, fragment.executionId(), declaration);
    }

    private static byte[] frame(ByteBuffer input) {
        int n = Short.toUnsignedInt(input.getShort());
        if (n == 0 || n > input.remaining()) throw invalid(ERROR);
        var value = new byte[n];
        input.get(value);
        return value;
    }

    private static String string(ByteBuffer input) {
        var bytes = frame(input);
        var value = new String(bytes, StandardCharsets.UTF_8);
        if (!java.util.Arrays.equals(bytes, value.getBytes(StandardCharsets.UTF_8))) throw invalid(ERROR);
        return value;
    }

    /** Only fresh durable entry can authorize an effect. This handle can subsequently prove that same entry. */
    public final class Proof {
        private final ReadRealtimeEventPublicationRequest request;

        private Proof(ReadRealtimeEventPublicationRequest request) {
            this.request = request;
        }

        public void requireCurrent(Call call) {
            posting.requireCurrentStep(call, request);
        }
    }

    public Merge begin(Original original, Generation generation) {
        var anchor = original.owner().anchor();
        var command = generation.preparation();
        command.requireLease(anchor.executionId(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                anchor.expiresAt().toEpochMilli());
        if (!original.selection().equals(generation.selection()) || !original.principal().equals(command.principal())
                || original.selection().dataset().orElseThrow().manifestSha256().isEmpty()) throw invalid(ERROR);
        return new Merge(original, generation);
    }

    /** Cumulative evidence contains only exact identities, lengths and digests. DATA remains on the data plane. */
    public final class Merge {
        private final Original original;
        private final Generation generation;
        private final byte[] header;
        private int step;
        private boolean unresolved;
        private byte[] evidence = new byte[0];

        private Merge(Original original, Generation generation) {
            this.original = original;
            this.generation = generation;
            header = encode(out -> {
                out.writeShort(0);
                out.writeByte(2);
                original.write(out);
                var plan = generation.plan();
                NativeRealtimeMergeCodec.digest(plan).writeTo(out);
                out.write(digestBytes(generation.fingerprint()));
                text(out, plan.getIntent().getTransactionUuid(), 1024);
                out.writeLong(plan.getDeadlineEpochMs());
                out.writeLong(plan.getControlEpoch());
                plan.getSelection().getStage().getStageSha256().writeTo(out);
                worker(out, plan.getTargetWorkerId(), plan.getTargetWorker());
            });
        }

        public Proof enter(Call call, Command command) {
            command.requireGeneration(generation);
            int next = switch (command.phase()) {
                case 1 -> 1;
                case 2 -> 3;
                case 3 -> 9;
                case 4 -> 11;
                default -> throw invalid(ERROR);
            };
            var receipt = advance(call, next, encode(out -> {
                if (command.observing()) {
                    worker(out, command.workerId(), command.request().getObserve().getObserverWorker());
                }
                out.write(command.digest());
            }));
            return new Proof(receipt.request());
        }

        public void join(Call call, Reply reply) {
            var command = reply.command();
            command.requireGeneration(generation);
            int next = switch (command.phase()) {
                case 1 -> 2;
                case 2 -> 4;
                case 3 -> 10;
                case 4 -> 12;
                default -> throw invalid(ERROR);
            };
            advance(call, next, encode(out -> {
                NativeRealtimeMergeCodec.digest(reply.result()).writeTo(out);
                if (command.preparing()) {
                    var prepared = reply.prepared(generation);
                    NativeRealtimeMergeCodec.digest(prepared.sealed()).writeTo(out);
                    var data = prepared.data();
                    text(out, data.relativePath(), 1024);
                    member(out, data);
                    member(out, prepared.frozen(SourceMutationOutputKind.TRANSACTION).output());
                    member(out, prepared.frozen(SourceMutationOutputKind.MANIFEST).output());
                } else if (command.writing()) {
                    text(out, reply.acknowledgedRevision().versionId(), 1024);
                }
            }));
        }

        public void start(Call call, SourceMutationOutputKind kind) {
            advance(call, slot(kind), new byte[0]);
        }

        public void acknowledge(Call call, SourceMutationOutputKind kind, String version) {
            advance(call, slot(kind) + 1, encode(out -> text(out, version, 1024)));
        }

        public RealtimeEventPublicationObservation adopt(Call call) {
            return advance(call, 13, new byte[0]).recorded().orElseThrow();
        }

        private record Receipt(ReadRealtimeEventPublicationRequest request,
                               Optional<RealtimeEventPublicationObservation> recorded) {}

        private Receipt advance(Call call, int next, byte[] suffix) {
            if (unresolved || step + 1 != next || call.deadline().toEpochMilli() != generation.plan().getDeadlineEpochMs()) {
                throw invalid(ERROR);
            }
            var cumulative = encode(out -> {
                out.write(evidence);
                out.write(suffix);
            });
            var body = encode(out -> {
                out.write(header);
                out.writeByte(next);
                out.write(cumulative);
            });
            var request = original.request(body);
            unresolved = true;
            Optional<RealtimeEventPublicationObservation> recorded = Optional.empty();
            if (next < 13 && next % 2 == 1) {
                // Lookup is never a source of dispatch or storage permission.
                SourceEffectPermit.enter(publication.mutation(body, call.deadline()),
                        SourceAuthorityEntered.Kind.EVENT_PUBLICATION, call.deadline(), call.workflow());
            } else {
                recorded = complete(call, request, next == 13);
            }
            step = next;
            evidence = cumulative;
            unresolved = false;
            return new Receipt(request, recorded);
        }
    }

    /** A lost mutation and resolution reply may still leave the exact cumulative evidence at the
     * authority. Check that same step within the original deadline. Never infer a Worker response
     * from an earlier issuance, another generation, or a different adopted head. */
    Optional<RealtimeEventPublicationObservation> complete(Call call, ReadRealtimeEventPublicationRequest request,
            boolean requireHead) {
        var expected = request.getOriginalEventStep();
        if (expected.isEmpty() || request.hasClaim()) throw invalid(ERROR);
        var operation = publication.mutation(expected.toByteArray(), call.deadline());
        try {
            if (operation.mutate(call.deadline(), call.workflow()) && !requireHead) return Optional.empty();
        } catch (StatusRuntimeException uncertain) {
            if (!SourceAuthorityChecks.unknownAck(uncertain.getStatus().getCode())) throw uncertain;
        }
        call.workflow().requireLive();
        var current = posting.selected(call, request);
        if (!expected.equals(current.getCurrentEventStep()) || requireHead && !current.hasMergedData()) {
            throw invalid(ERROR);
        }
        return Optional.of(current);
    }

    private static int slot(SourceMutationOutputKind kind) {
        return switch (kind) {
            case TRANSACTION -> 5;
            case MANIFEST -> 7;
            default -> throw invalid(ERROR);
        };
    }

    private static void worker(DataOutputStream out, String id, WorkerExecutionIdentity worker) throws IOException {
        text(out, id, 1024);
        text(out, worker.getAdmissionDomainId(), 1024);
        text(out, worker.getIncarnationId(), 1024);
    }

    private static void member(DataOutputStream out, SourceMutationOutput output) throws IOException {
        out.writeLong(output.target().sizeBytes());
        out.write(digestBytes(output.sha256()));
    }
}
