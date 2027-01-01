// SPDX-License-Identifier: Apache-2.0
package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.LanceScalarIndexMemberPutRequest;
import org.pangrova.protocol.v2.LanceScalarIndexMemberPutResult;
import org.pangrova.protocol.v2.LanceScalarIndexObserveRequest;
import org.pangrova.protocol.v2.LanceScalarIndexObserveResult;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareResult;
import org.pangrova.protocol.v2.LanceScalarIndexRetireRequest;
import org.pangrova.protocol.v2.LanceScalarIndexRetireResult;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;
import org.pangrova.protocol.v2.DatasetScanPartitionsResult;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareRequest;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.*;

/** A receipt for an exact Worker command. It never denotes a completed build or publication. */
public final class LanceOfficialBtreeIssuance {
    private static final int MAX_FRAME = 512 * 1024;
    private final Channel channel;
    private final SourceAuthorityMutationRequest request;
    private final LanceOfficialBtreeClaim.Receipt qualification;
    private final Instant deadline;
    private final long revision;
    private final ByteString digest;

    private LanceOfficialBtreeIssuance(Channel channel, SourceAuthorityMutationRequest request,
            LanceOfficialBtreeClaim.Receipt qualification, Instant deadline, long revision, ByteString digest) {
        this.channel = channel;
        this.request = request;
        this.qualification = qualification;
        this.deadline = deadline;
        this.revision = revision;
        this.digest = digest;
    }

    static LanceOfficialBtreeIssuance schema(Channel channel, ReadRoute route,
            LanceOfficialBtreeClaim.Receipt qualification, DatasetScanPartitionsRequest scan,
            Instant deadline, MetaCallDeadline workflow) {
        if (scan.getDeadlineEpochMs() != deadline.toEpochMilli() || !scan.getIncludeOriginalFields()
                || !scan.hasOriginalOssSelectedOwner() || !scan.getOriginalOssSelectedOwner().getWorkerId()
                    .equals(qualification.original().observer().worker())) {
            throw new SecurityException("Changed original B-tree schema observer");
        }
        byte[] body = encode(out -> {
            prefix(out, 4, qualification);
            message(out, scan.toByteString(), 16 * 1024);
        });
        return issue(channel, route, qualification, "SCHEMA", body, deadline, workflow, -1, qualification.revision());
    }

    /** Issuing a build requires the original schema receipt and the exact observer response. */
    public LanceOfficialBtreeIssuance prepare(String targetPayloadSha256, DatasetScanPartitionsResult observed,
            LanceScalarIndexPrepareRequest build, MetaCallDeadline workflow) {
        if (request.getLanceOfficialBtree().getCanonicalOriginalBody().byteAt(0) != 4 || build.getDeadlineEpochMs() != deadline.toEpochMilli()
                || !build.getTargetWorkerId().equals(qualification.original().builder().worker())) {
            throw new SecurityException("Changed original B-tree schema issuance or builder");
        }
        byte[] body = encode(out -> {
            prefix(out, 2, qualification);
            out.write(digestBytes(targetPayloadSha256));
            out.writeLong(revision);
            digest.writeTo(out);
            message(out, observed.toByteString(), 64 * 1024);
            message(out, build.toByteString(), 12 * 1024);
        });
        return next("ISSUE", body, workflow, -1, revision);
    }

    public LanceOfficialBtreeIssuance prepared(LanceScalarIndexPrepareResult result, MetaCallDeadline workflow) {
        requireTag(2);
        return link(3, "PREPARED", result.toByteString(), 384 * 1024, workflow);
    }

    public final class Slot {
        private final int ordinal;
        private final UUID id;
        private final LanceOfficialBtreeIssuance started;

        private Slot(int ordinal, UUID id, Optional<LanceScalarIndexMemberPutRequest> member, MetaCallDeadline workflow) {
            if (ordinal < 0 || ordinal >= 10 || member.filter(m -> m.getOrdinal() != ordinal
                    || !m.getReservationId().equals(id.toString()) || m.hasAcknowledgedRevision()).isPresent()) {
                throw new IllegalArgumentException("Changed original B-tree output slot");
            }
            this.ordinal = ordinal;
            this.id = id;
            started = next("SLOT-START", encode(out -> {
                slot(out, 5);
                optional(out, member.map(LanceScalarIndexMemberPutRequest::toByteString), 16 * 1024);
            }), workflow, ordinal, revision);
        }

        private void slot(DataOutputStream out, int tag) throws IOException {
            parent(out, tag);
            out.writeInt(ordinal);
            out.writeLong(id.getMostSignificantBits());
            out.writeLong(id.getLeastSignificantBits());
        }

        public LanceOfficialBtreeIssuance started() { return started; }

        public LanceOfficialBtreeIssuance acknowledge(LanceReadObjectReceipt receipt,
                Optional<LanceScalarIndexMemberPutResult> member, MetaCallDeadline workflow) {
            return next("SLOT-ACK", encode(out -> {
                slot(out, 6);
                out.writeLong(started.revision);
                started.digest.writeTo(out);
                message(out, receipt.toByteString(), 4096);
                optional(out, member.map(LanceScalarIndexMemberPutResult::toByteString), 4096);
            }), workflow, ordinal, started.revision);
        }
    }

    public Slot start(int ordinal, UUID id, Optional<LanceScalarIndexMemberPutRequest> member,
            MetaCallDeadline workflow) {
        requireTag(3);
        return new Slot(ordinal, id, member, workflow);
    }

    public LanceOfficialBtreeIssuance observe(LanceScalarIndexObserveRequest observation, MetaCallDeadline workflow) {
        requireTag(6);
        return link(7, "OBSERVE", observation.toByteString(), 48 * 1024, workflow);
    }

    public LanceOfficialBtreeIssuance observed(LanceScalarIndexObserveResult result, MetaCallDeadline workflow) {
        requireTag(7);
        return link(8, "OBSERVED", result.toByteString(), 48 * 1024, workflow);
    }

    /** Independent observation must precede the conditional head switch. */
    public LanceOfficialBtreeIssuance publish(MetaCallDeadline workflow) {
        requireTag(8);
        return next("PUBLISH", encode(out -> parent(out, 9)), workflow, -1, revision);
    }

    /** Record the builder's real same-stage retirement after the publication receipt. */
    public LanceOfficialBtreeIssuance retire(LanceScalarIndexRetireRequest retire,
            LanceScalarIndexRetireResult result, MetaCallDeadline workflow) {
        requireTag(9);
        return next("RETIRE", encode(out -> {
            parent(out, 10);
            message(out, retire.toByteString(), 100 * 1024);
            message(out, result.toByteString(), 4096);
        }), workflow, -1, revision);
    }

    private void requireTag(int tag) {
        if (request.getLanceOfficialBtree().getCanonicalOriginalBody().byteAt(0) != tag) {
            throw new IllegalStateException("Unexpected original B-tree phase");
        }
    }

    private void parent(DataOutputStream out, int tag) throws IOException {
        capture(out, tag, qualification);
        out.writeLong(revision);
        digest.writeTo(out);
    }

    private LanceOfficialBtreeIssuance link(int tag, String action, ByteString result, int limit,
            MetaCallDeadline workflow) {
        return next(action, encode(out -> {
            parent(out, tag);
            message(out, result, limit);
        }), workflow, -1, revision);
    }

    private LanceOfficialBtreeIssuance next(String action, byte[] body, MetaCallDeadline workflow,
            int ordinal, long minimum) {
        return issue(channel, request.getRoute(), qualification, action, body, deadline, workflow, ordinal, minimum);
    }

    private static void optional(DataOutputStream out, Optional<ByteString> member, int limit) throws IOException {
        if (member.isPresent()) message(out, member.orElseThrow(), limit);
        else out.writeInt(0);
    }

    private static void prefix(DataOutputStream out, int tag, LanceOfficialBtreeClaim.Receipt original)
            throws IOException {
        capture(out, tag, original);
        out.writeLong(original.revision());
        original.digest().writeTo(out);
    }

    private static void capture(DataOutputStream out, int tag, LanceOfficialBtreeClaim.Receipt original)
            throws IOException {
        var capture = original.original().source().canonical();
        if (capture.size() > 2048) throw new IllegalArgumentException("Unbounded original B-tree capture");
        out.writeByte(tag);
        frame(out, capture.toByteArray());
    }

    private static void message(DataOutputStream out, ByteString value, int limit) throws IOException {
        if (value.isEmpty() || value.size() > limit) throw new IllegalArgumentException("Invalid B-tree evidence size");
        out.writeInt(value.size());
        value.writeTo(out);
    }

    private static LanceOfficialBtreeIssuance issue(Channel channel, ReadRoute route,
            LanceOfficialBtreeClaim.Receipt qualification, String action, byte[] body, Instant deadline,
            MetaCallDeadline workflow, int ordinal, long minimum) {
        var source = qualification.original().source();
        String domain = "PANGROVA-META-LANCE-OSS-BTREE-" + action;
        var operation = ByteString.copyFrom(hash(ascii(domain + "-ORIGINAL-V1\0"), encode(out -> {
            writeOwner(out, source.owner());
            out.write(digestBytes(source.acceptance()));
            if (ordinal >= 0) out.writeInt(ordinal);
        })));
        var wire = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_LANCE_OFFICIAL_BTREE_VALUE, operation, body, deadline);
        var request = SourceAuthorityChecks.original(route, operation, wire.intentSha256(), deadline)
                .setLanceOfficialBtree(wire.envelope()).build();
        SourceAuthorityMutationReceipt response;
        switch (body[0]) {
            case 2, 4, 5, 7, 9 -> {
                // A replayed or resolved START is not a permit, even when its digest is identical.
                var fresh = new java.util.concurrent.atomic.AtomicReference<SourceAuthorityMutationReceipt>();
                var mutation = new SourceMutationCall<Boolean>(channel, request, receipt -> {
                    requireReceipt(request, receipt);
                    fresh.set(receipt);
                    return true;
                }, reason -> false, false);
                SourceEffectPermit.enter(mutation, SourceAuthorityEntered.Kind.NATIVE_PROVIDER, deadline, workflow);
                response = fresh.get();
            }
            case 3, 6, 8, 10 -> {
                response = SourceMutation.submit(channel, request, deadline, workflow, MAX_FRAME);
                requireReceipt(request, response);
            }
            default -> throw new IllegalStateException("Unknown original B-tree action");
        }
        if (response.getAppliedRevision() <= minimum || Long.compareUnsigned(
                response.getAppliedRevision(), route.getDirectoryRevision()) <= 0) {
            throw new SecurityException("B-tree command precedes its parent");
        }
        return new LanceOfficialBtreeIssuance(channel, request, qualification, deadline,
                response.getAppliedRevision(), response.getLanceOfficialBtreeSha256());
    }

    /** A Worker callback must never submit another command on an absent or ambiguous status. */
    public void requireOriginal(MetaCallDeadline workflow) {
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, SourceAuthorityChecks.resolutionMethod(MAX_FRAME),
                ResolveSourceAuthorityRequest.newBuilder().setOriginal(request)
                        .setStatusDeadline(MetaWireCodec.encodeInstant(deadline)).build(), MAX_FRAME, workflow);
        if (!response.hasReceipt() || response.getReceipt().getAppliedRevision() != revision) {
            throw new SecurityException("Unconfirmed original B-tree issuance");
        }
        requireReceipt(request, response.getReceipt());
        if (!digest.equals(response.getReceipt().getLanceOfficialBtreeSha256())) {
            throw new SecurityException("B-tree callback differs from the original committed receipt");
        }
    }

    private static void requireReceipt(SourceAuthorityMutationRequest request,
            SourceAuthorityMutationReceipt response) {
        SourceAuthorityChecks.requireReceipt(request, response);
        if (!response.hasLanceOfficialBtreeSha256()) throw new SecurityException("Missing original B-tree issuance");
        // This is the authority's receipt over the applied LogId, epoch, deadline and command.
        SourceAuthorityChecks.copyDigest(response.getLanceOfficialBtreeSha256().toByteArray(), "B-tree receipt");
    }
}
