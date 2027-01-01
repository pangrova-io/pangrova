package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetadataPage;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.ReadRunningStreamsRequest;
import org.pangrova.protocol.meta.v1.ReadRunningStreamsResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.SourceIntentKind;
import org.pangrova.protocol.meta.v1.StreamCommitProgress;
import org.pangrova.protocol.meta.v1.StreamEnrollment;
import org.pangrova.protocol.meta.v1.StreamInitialOffset;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.Optional;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One complete provider selection, fenced at Apply by the original maintenance lease. */
@Internal
public final class StreamCheckpointClient {
    private static final int MAX_PARTITIONS = 128;
    private static final int MAX_IDENTIFIER = 255;
    private static final int MAX_TEXT = 1024;
    private static final int MAX_ENROLLMENT = 48 * 1024;
    private static final int UUID_BYTES = 16;
    private static final int NANOS_PER_SECOND = 1_000_000_000;
    private static final int EARLIEST = 1;
    private static final int LATEST = 2;
    private static final int GROUP_COMMITTED = 3;
    private static final String INVALID = "Invalid stream checkpoint";
    private static final byte[] DOMAIN = ascii("PANGROVA-META-STREAM-FREEZE-V17\0");
    private final Channel channel;
    private final ReadRoute route;

    StreamCheckpointClient(Channel channel, ReadRoute route) {
        this.channel = channel;
        this.route = route;
    }

    private static final int PAGE_SIZE = 8;
    private static final int MAX_FRAME = 64 * 1024;
    private static final io.grpc.MethodDescriptor<ReadRunningStreamsRequest, ReadRunningStreamsResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadRunningStreamsMethod(),
                    ReadRunningStreamsResponse.parser(), MAX_FRAME);

    /** Reject a same-name replacement before allocating an execution or issuing any external write. */
    public static void requireTable(Optional<StreamCommitProgress> progress, java.util.UUID expected) {
        if (expected == null || expected.equals(new java.util.UUID(0, 0))) throw invalid(INVALID);
        progress.ifPresent(value -> {
            var bytes = value.getTableUuid().asReadOnlyByteBuffer();
            if (bytes.remaining() != UUID_BYTES || bytes.getLong() != expected.getMostSignificantBits()
                    || bytes.getLong() != expected.getLeastSignificantBits()) {
                throw new SecurityException("CDC target table has been replaced");
            }
        });
    }

    public record Current(Scope scope, String name, java.util.UUID checkpoint, long epoch) {
        public ByteString cursor() {
            var bytes = java.nio.ByteBuffer.allocate(UUID_BYTES)
                    .putLong(checkpoint.getMostSignificantBits()).putLong(checkpoint.getLeastSignificantBits());
            return ByteString.copyFrom(bytes.array());
        }
    }

    /** One bounded page under the current source route and original maintenance holder. */
    MetadataPage<Current, ByteString> discover(CoordinatorProcessFence holder, long term, Optional<ByteString> after,
            Instant deadline, MetaCallDeadline workflow) throws java.io.IOException {
        CoordinatorMembershipIntentCodec.requireFence(holder);
        if (term <= 0) throw invalid(INVALID);
        var query = ReadRunningStreamsRequest.newBuilder().setRoute(route).setHolder(holder).setEpoch(term)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        after.ifPresent(query::setAfter);
        var request = query.build();
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, READ, request, MAX_FRAME, workflow);
        if (response.hasUnavailable()) {
            throw new java.io.IOException("Running stream selection refused: "
                    + SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var page = response.getPage();
        if (!response.hasPage() || !page.getSelection().equals(request)
                || page.getStreamsCount() > PAGE_SIZE || page.getAuthorizationRevision() <= 0) throw invalid(INVALID);
        var observed = ReadObservationChecks.requireReadCut(route, page.getSelection().getRoute(),
                page.getApplied(), page.getObservedAt(), deadline);
        var expires = ReadObservationChecks.requireExpiry(observed,
                page.getObservationExpiresAt(), deadline, INVALID);
        workflow.limit(expires);
        return decode(page, after, expires);
    }

    static MetadataPage<Current, ByteString> decode(org.pangrova.protocol.meta.v1.RunningStreamPage page,
            Optional<ByteString> after, Instant expires) {
        var order = ByteString.unsignedLexicographicalComparator();
        var previous = after.orElse(ByteString.EMPTY);
        var rows = new java.util.ArrayList<Current>();
        for (var row : page.getStreamsList()) {
            var id = row.getCheckpoint();
            if (id.size() != UUID_BYTES || order.compare(previous, id) >= 0
                    || row.getName().isBlank() || row.getEpoch() < 0) throw invalid(INVALID);
            var key = id.asReadOnlyByteBuffer();
            rows.add(new Current(new Scope(row.getTenant(), row.getPrincipal(), page.getAuthorizationRevision()),
                    row.getName(), new java.util.UUID(key.getLong(), key.getLong()), row.getEpoch()));
            previous = id;
        }
        if (page.hasNext() && (page.getNext().size() != UUID_BYTES
                || order.compare(after.orElse(ByteString.EMPTY), page.getNext()) >= 0
                || order.compare(previous, page.getNext()) > 0)) {
            throw invalid(INVALID);
        }
        return new MetadataPage<>(rows, page.hasNext() ? Optional.of(page.getNext()) : Optional.empty(), expires);
    }

    public sealed interface Result permits Confirmed, Refused, Unknown {}

    public record Confirmed(long appliedRevision) implements Result {}

    public record Refused(Reason reason) implements Result {}

    public record Unknown() implements Result {}

    static Optional<org.pangrova.protocol.meta.v1.StreamCommitProgress> progress(
            org.pangrova.protocol.meta.v1.StreamDefinitionRecord row, long applied) {
        if (!row.hasProgress()) return Optional.empty();
        var value = row.getProgress();
        var initial = row.getEnrollment();
        if (!row.hasEnrollment() || value.getAppliedRevision() <= 0 || value.getAppliedRevision() > applied
                || value.getTableUuid().size() != UUID_BYTES || value.getPointsCount() == 0
                || value.getTableUuid().equals(ByteString.copyFrom(new byte[UUID_BYTES]))
                || (initial.hasWatermark() && value.getPointsCount() != initial.getPartitionsCount())
                || value.getPointsCount() > initial.getPartitionsCount()
                || (!initial.hasWatermark() && (!value.getBlocked() || value.hasFrontier()))) {
            throw invalid(INVALID);
        }
        SourceAuthorityChecks.requireNonzeroDigest(value.getCommitFingerprint().toByteArray(), INVALID);
        requirePositions(initial, value);
        return Optional.of(value);
    }

    private static void requirePositions(StreamEnrollment initial,
            org.pangrova.protocol.meta.v1.StreamCommitProgress value) {
        int index = 0;
        var frontier = value.hasFrontier() ? MetaWireCodec.decodeInstant(value.getFrontier()) : null;
        Instant minimum = null;
        boolean complete = true;
        for (var point : value.getPointsList()) {
            var maximum = point.hasMaximum() ? MetaWireCodec.decodeInstant(point.getMaximum()) : null;
            if (frontier != null && (maximum == null || maximum.isBefore(frontier))) throw invalid(INVALID);
            if (maximum == null) complete = false;
            else if (minimum == null || maximum.isBefore(minimum)) minimum = maximum;
            while (index < initial.getPartitionsCount()) {
                var original = initial.getPartitions(index);
                if (point.getTopic().equals(original.getTopic()) && point.getPartition() == original.getPartition()) {
                    break;
                }
                index++;
            }
            if (index == initial.getPartitionsCount() || point.getNext() < initial.getPartitions(index).getNext()) {
                throw invalid(INVALID);
            }
            index++;
        }
        // A blocked stream may retain an older frontier, but an active one must match the entire committed cut.
        if (!value.getBlocked() && complete) {
            var policy = initial.getWatermark();
            try {
                if (minimum == null || !minimum.minusSeconds(policy.getSeconds()).minusNanos(policy.getNanos())
                        .equals(frontier)) throw invalid(INVALID);
            } catch (java.time.DateTimeException | ArithmeticException invalidTime) {
                throw invalid(INVALID);
            }
        }
    }

    static Optional<StreamEnrollment> enrollment(boolean exact, StreamEnrollment value) {
        if (value == null) return Optional.empty();
        if (!exact || value.getProvider().isBlank() || value.getIncarnation().isBlank()
                || value.getPartitionsCount() == 0 || value.getPartitionsCount() > MAX_PARTITIONS
                || value.getSerializedSize() > MAX_ENROLLMENT) throw invalid(INVALID);
        StreamInitialOffset previous = null;
        for (var row : value.getPartitionsList()) {
            validatePosition(row);
            if (previous != null) {
                int order = Arrays.compareUnsigned(previous.getTopic().getBytes(StandardCharsets.UTF_8),
                        row.getTopic().getBytes(StandardCharsets.UTF_8));
                if (order > 0 || (order == 0 && row.getPartition() <= previous.getPartition())) throw invalid(INVALID);
            }
            previous = row;
        }
        validateWatermark(value);
        return Optional.of(value);
    }

    private static void validatePosition(StreamInitialOffset row) {
        if (row.getTopic().isBlank() || row.getPartition() < 0 || row.getBegin() < 0
                || row.getNext() < row.getBegin() || row.getNext() > row.getEnd()
                || row.getOrigin() < EARLIEST || row.getOrigin() > GROUP_COMMITTED
                || (row.getOrigin() == EARLIEST && row.getNext() != row.getBegin())
                || (row.getOrigin() == LATEST && row.getNext() != row.getEnd())) throw invalid(INVALID);
    }

    private static void validateWatermark(StreamEnrollment value) {
        if (value.hasWatermark()) {
            var policy = value.getWatermark();
            if (value.getPartitionsList().stream().anyMatch(row -> row.getNext() != 0)
                    || policy.getPolicyId().size() != UUID_BYTES
                    || policy.getPolicyId().equals(ByteString.copyFrom(new byte[UUID_BYTES]))
                    || policy.getSeconds() < 0 || policy.getNanos() < 0
                    || policy.getNanos() >= NANOS_PER_SECOND) throw invalid(INVALID);
        }
    }

    public record Selection(Scope scope, Definition definition, StreamEnrollment observation,
                            SourceCoordinatorActor actor, CoordinatorProcessFence holder, long term) {
        public Selection {
            CoordinatorMembershipIntentCodec.requireFence(holder);
            if (definition.suspended() || term <= 0
                    || !actor.coordinatorId().equals(holder.getIdentity().getCoordinatorId())
                    || !actor.coordinatorIncarnation().equals(holder.getIdentity().getIncarnation())) {
                throw invalid(INVALID);
            }
            enrollment(true, java.util.Objects.requireNonNull(observation));
        }

        SourceAuthorityMutationRequest request(ReadRoute route, Instant deadline) {
            var body = encode(out -> {
                out.write(actor.certificateSha256());
                out.writeLong(actor.enrollmentRevision());
                CoordinatorMembershipIntentCodec.fence(out, holder);
                out.writeLong(term);
                out.writeLong(scope.authorizationRevision());
                out.writeLong(definition.epoch());
                text(out, scope.tenant(), MAX_TEXT);
                text(out, scope.principal(), MAX_TEXT);
                text(out, scope.tenant(), MAX_TEXT);
                text(out, definition.table().catalog(), MAX_TEXT);
                text(out, definition.table().schema(), MAX_TEXT);
                text(out, definition.table().table(), MAX_TEXT);
                text(out, definition.name(), MAX_IDENTIFIER);
                out.writeLong(definition.checkpoint().getMostSignificantBits());
                out.writeLong(definition.checkpoint().getLeastSignificantBits());
                append(out, observation);
            });
            var operation = ByteString.copyFrom(hash(DOMAIN, body));
            var command = SourcePublicationIntentCodec.command(
                    SourceIntentKind.SOURCE_INTENT_KIND_STREAM_CHECKPOINT_VALUE, operation, body, deadline);
            return SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                    .setStreamCheckpoint(command.envelope()).build();
        }
    }

    private static void append(java.io.DataOutputStream out, StreamEnrollment observation)
            throws java.io.IOException {
        text(out, observation.getProvider(), MAX_IDENTIFIER);
        text(out, observation.getIncarnation(), MAX_TEXT);
        out.writeShort(observation.getPartitionsCount());
        for (var row : observation.getPartitionsList()) {
            text(out, row.getTopic(), MAX_IDENTIFIER);
            out.writeInt(row.getPartition());
            out.writeLong(row.getBegin());
            out.writeLong(row.getEnd());
            out.writeByte(row.getOrigin());
            out.writeLong(row.getNext());
        }
        out.writeBoolean(observation.hasWatermark());
        if (observation.hasWatermark()) {
            var policy = observation.getWatermark();
            out.write(policy.getPolicyId().toByteArray());
            out.writeLong(policy.getSeconds());
            out.writeInt(policy.getNanos());
        }
    }

    /** No retry after a lost response. Only the exact original receipt may confirm the selection. */
    public Result freeze(Selection selection, Instant deadline, MetaCallDeadline workflow) {
        var request = selection.request(route, deadline);
        return new SourceMutationCall<Result>(channel, request, receipt -> {
            SourceAuthorityChecks.requireReceipt(request, receipt);
            if (!request.getOperationId().equals(receipt.getStreamCheckpointSha256())) throw invalid(INVALID);
            return new Confirmed(receipt.getAppliedRevision());
        }, Refused::new, new Unknown()).mutate(deadline, workflow);
    }
}
