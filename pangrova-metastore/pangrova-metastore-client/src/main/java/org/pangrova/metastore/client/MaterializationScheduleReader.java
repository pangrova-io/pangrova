package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.MaterializationScheduleSelector;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsRequest;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/** A current maintenance holder can discover due facts, not acquire execution by reading them. */
@Internal
public final class MaterializationScheduleReader {
    public static final int MAX_PAGE = 32;
    private static final int MAX_CURSOR = 2048;
    private static final MethodDescriptor<ReadMaterializationPublicationsRequest,
            ReadMaterializationPublicationsResponse> READ = MetaWireCodec.boundedResponse(
                    SourceAuthorityServiceGrpc.getReadMaterializationPublicationsMethod(),
                    ReadMaterializationPublicationsResponse.parser(), 1024 * 1024);
    private final Channel channel;
    private final ReadRoute route;
    private final CoordinatorProcessFence holder;
    private final long epoch;

    MaterializationScheduleReader(Channel channel, ReadRoute route, CoordinatorProcessFence holder, long epoch) {
        CoordinatorMembershipIntentCodec.requireFence(holder);
        if (epoch <= 0) throw new IllegalArgumentException("Missing materialization maintenance term");
        this.channel = Objects.requireNonNull(channel);
        this.route = Objects.requireNonNull(route);
        this.holder = holder;
        this.epoch = epoch;
    }

    public sealed interface Result permits Page, CleanupPage, Unavailable { }

    public record Unavailable(SourceAuthorityUnavailable.Reason reason) implements Result { }

    public record Due(String tenant, String principal, MaterializationAuthorityClient.Name name,
                      String catalogIncarnation, long catalogRevision, boolean dynamicTable,
                      SourceIssuerIntentCodec.ScheduledMaterialization original, long targetLagMillis) {
        public Due {
            var owner = new SourceIssuerIntentCodec.Owner(tenant, principal);
            Objects.requireNonNull(owner);
            Objects.requireNonNull(name);
            Objects.requireNonNull(original);
            if (catalogRevision <= 0 || catalogIncarnation.isBlank() || targetLagMillis <= 0
                    || !SourceIssuerIntentCodec.materializationOccurrenceKey(tenant, name.catalog(), name.schema(),
                            name.table(), original.incarnation(), original.occurrence()).equals(original.key())) {
                throw invalid("Scheduled materialization differs from the original logical occurrence");
            }
        }
    }

    public record Page(Optional<ByteString> lastVisited, boolean complete, List<Due> rows,
                       Instant expiresAt) implements Result {
        public Page {
            Objects.requireNonNull(lastVisited);
            rows = List.copyOf(rows);
            Objects.requireNonNull(expiresAt);
        }
    }

    public record CleanupPage(Optional<ByteString> lastVisited, boolean complete,
                              Optional<MaterializationGcOperation> candidate) implements Result { }

    public Result read(Optional<ByteString> after, int limit, Instant deadline, MetaCallDeadline budget) {
        return select(after, limit, deadline, budget, false);
    }

    /** A cleanup scan never returns a refresh occurrence or authorizes provider I/O. */
    public Result readCleanup(Optional<ByteString> after, Instant deadline, MetaCallDeadline budget) {
        return select(after, 1, deadline, budget, true);
    }

    private Result select(Optional<ByteString> after, int limit, Instant deadline, MetaCallDeadline budget,
            boolean collect) {
        Objects.requireNonNull(after);
        if (limit < 1 || limit > MAX_PAGE || after.filter(MaterializationScheduleReader::badCursor).isPresent()) {
            throw new IllegalArgumentException("Invalid materialization schedule page");
        }
        budget.limit(deadline);
        var selector = MaterializationScheduleSelector.newBuilder().setHolder(holder).setEpoch(epoch).setLimit(limit)
                .setCollectGarbage(collect);
        after.ifPresent(selector::setAfter);
        var result = MetaClient.unary(channel, READ,
                ReadMaterializationPublicationsRequest.newBuilder().setRoute(route)
                        .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setScheduleSelector(selector)
                        .build(), 64 * 1024, budget);
        if (result.hasUnavailable()) return new Unavailable(SourceAuthorityChecks.requireReason(result.getUnavailable()));
        if (!result.hasSchedulePage()) throw invalid("Missing materialization schedule observation");
        var value = result.getSchedulePage();
        var at = ReadObservationChecks.requireReadCut(route, value.getRoute(), value.getApplied(),
                value.getObservedAt(), deadline);
        var expires = ReadObservationChecks.requireExpiry(at, value.getObservationExpiresAt(), deadline,
                "Invalid materialization schedule observation expiry");
        var last = value.hasLastVisited() ? Optional.of(value.getLastVisited()) : Optional.<ByteString>empty();
        if (!value.getHolder().equals(holder) || !value.hasEpoch() || value.getEpoch() != epoch
                || value.hasAfter() != after.isPresent()
                || after.filter(cursor -> !cursor.equals(value.getAfter())).isPresent()
                || value.getAuthorizationRevision() <= 0 || value.getCollectGarbage() != collect
                || value.getRowsCount() > (collect ? 0 : limit) || value.getGcRowsCount() > (collect ? 1 : 0)
                || value.getGcRowsCount() > 0 && last.isEmpty()
                || last.filter(MaterializationScheduleReader::badCursor).isPresent()
                || !value.getComplete() && last.isEmpty()
                || after.isPresent() && last.filter(cursor ->
                        ByteString.unsignedLexicographicalComparator().compare(cursor, after.orElseThrow()) <= 0).isPresent()) {
            throw invalid("Changed materialization schedule holder or page progress");
        }
        if (collect) {
            budget.limit(expires);
            var candidate = value.getGcRowsList().stream().findFirst().map(row ->
                    new MaterializationGcOperation(channel, route, holder, epoch, value.getAuthorizationRevision(),
                            row, at, expires, budget));
            return new CleanupPage(last, value.getComplete(), candidate);
        }
        var rows = new ArrayList<Due>(value.getRowsCount());
        var keys = new HashSet<String>();
        var term = new SourceIssuerIntentCodec.ScheduledQuality(epoch, holder.getGeneration(), holder.getToken());
        for (var row : value.getRowsList()) {
            var original = row.getOriginal();
            if (!row.hasOriginal() || !original.hasOccurrence()) throw invalid("Missing original scheduled occurrence");
            Instant occurrence = MetaWireCodec.decodeInstant(original.getOccurrence());
            if (occurrence.isAfter(at) || original.getAuthorizationRevision() != value.getAuthorizationRevision()) {
                throw invalid("Different scheduled materialization authorization or due time");
            }
            var run = new SourceIssuerIntentCodec.ScheduledMaterialization(term, uuid(original.getIncarnation()),
                    occurrence, java.util.HexFormat.of().formatHex(original.getOccurrenceSha256().toByteArray()),
                    original.getDefinitionRevision(), original.getObjectEpoch(), uuid(original.getGeneration()),
                    original.getScheduleVersion(), original.getAuthorizationRevision());
            if (!keys.add(run.key())) throw invalid("Duplicate original scheduled occurrence");
            rows.add(new Due(row.getTenant(), row.getPrincipal(),
                    new MaterializationAuthorityClient.Name(row.getCatalog(), row.getSchema(), row.getName()),
                    row.getCatalogIncarnation(), row.getCatalogRevision(), row.getDynamicTable(), run,
                    row.getTargetLagMs()));
        }
        if (!rows.isEmpty() && last.isEmpty()) throw invalid("Rows without an observed scan position");
        budget.limit(expires);
        return new Page(last, value.getComplete(), rows, expires);
    }

    private static boolean badCursor(ByteString cursor) {
        return cursor.isEmpty() || cursor.size() > MAX_CURSOR;
    }

    private static UUID uuid(ByteString value) {
        if (value.size() != 16) throw invalid("Wrong materialization identity length");
        var bytes = value.asReadOnlyByteBuffer();
        return new UUID(bytes.getLong(), bytes.getLong());
    }
}
