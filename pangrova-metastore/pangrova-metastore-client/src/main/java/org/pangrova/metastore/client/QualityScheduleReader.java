package org.pangrova.metastore.client;

import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Rule;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadScheduledQualityRulesRequest;
import org.pangrova.protocol.meta.v1.ReadScheduledQualityRulesResponse;
import org.pangrova.protocol.meta.v1.ScheduledQualityRulesObservation;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/** Term-scoped scheduler discovery. A returned rule cannot authorize query admission. */
@Internal
public final class QualityScheduleReader {
    public static final int MAX_PAGE = 16;
    private static final MethodDescriptor<ReadScheduledQualityRulesRequest, ReadScheduledQualityRulesResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadScheduledQualityRulesMethod(),
                    ReadScheduledQualityRulesResponse.parser(), 1024 * 1024);
    private final Channel channel;
    private final ReadRoute route;
    private final CoordinatorProcessFence holder;
    private final long epoch;

    QualityScheduleReader(Channel channel, ReadRoute route, CoordinatorProcessFence holder, long epoch) {
        CoordinatorMembershipIntentCodec.requireFence(holder);
        if (epoch <= 0) throw new IllegalArgumentException("Missing maintenance epoch");
        this.channel = Objects.requireNonNull(channel);
        this.route = Objects.requireNonNull(route);
        this.holder = holder;
        this.epoch = epoch;
    }

    public sealed interface Result permits Page, Unavailable {}

    public record Unavailable(SourceAuthorityUnavailable.Reason reason) implements Result {}

    public record ScheduledRule(Scope scope, long catalogRevision, Rule rule) {}

    /** Observed IDs include ineligible rows and are private to the maintenance process. */
    public record Page(long horizon, long lastVisited, List<Long> observedIds, List<ScheduledRule> rows,
            Instant expiresAt) implements Result {
        public Page {
            observedIds = List.copyOf(observedIds);
            rows = List.copyOf(rows);
        }
    }

    /** Capture the upper bound without starting a scan. */
    public Result horizon(Instant deadline, MetaCallDeadline budget) {
        return read(0, 0, 0, deadline, budget);
    }

    /** Read a bounded interval. This is also an exact lookup for (ruleId - 1, ruleId]. */
    public Result page(long after, long through, int limit, Instant deadline, MetaCallDeadline budget) {
        if (after < 0 || after >= through || limit < 1 || limit > MAX_PAGE) {
            throw new IllegalArgumentException("Invalid quality schedule interval");
        }
        return read(after, through, limit, deadline, budget);
    }

    private Result read(long after, long through, int limit, Instant deadline, MetaCallDeadline budget) {
        budget.limit(deadline);
        var request = ReadScheduledQualityRulesRequest.newBuilder().setRoute(route).setHolder(holder)
                .setEpoch(epoch).setAfter(after).setLimit(limit)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        if (limit > 0) request.setThrough(through);
        var result = MetaClient.unary(channel, READ, request.build(), 64 * 1024, budget);
        if (result.hasUnavailable()) {
            return new Unavailable(SourceAuthorityChecks.requireReason(result.getUnavailable()));
        }
        var value = result.getObservation();
        var at = ReadObservationChecks.requireReadCut(route, value.getRoute(), value.getApplied(),
                value.getObservedAt(), deadline);
        var expires = ReadObservationChecks.requireExpiry(at, value.getObservationExpiresAt(), deadline,
                "Invalid maintenance discovery expiry");
        long cut = value.getApplied().getIndex();
        long horizon = limit == 0 ? cut : through;
        if (cut <= 0 || cut < horizon || !value.getHolder().equals(holder)
                || !value.hasEpoch() || value.getEpoch() != epoch
                || !value.hasAfter() || value.getAfter() != after
                || !value.hasHorizon() || value.getHorizon() != horizon || !value.hasLastVisited()
                || !value.hasAuthorizationRevision() || value.getAuthorizationRevision() <= 0) {
            throw invalid("Changed quality schedule term or interval");
        }
        try {
            var page = decode(value, limit, at, expires);
            budget.limit(expires);
            return page;
        } catch (IllegalArgumentException malformed) {
            throw invalid("Invalid scheduled quality rule");
        }
    }

    private static Page decode(ScheduledQualityRulesObservation value, int limit, Instant at, Instant expires) {
        var ids = value.getObservedIdsList();
        if (ids.size() > limit || value.getRowsCount() > ids.size()) {
            throw invalid("Excessive quality schedule page");
        }
        long previous = value.getAfter();
        for (long id : ids) {
            if (id <= previous || id > value.getHorizon()) throw invalid("Invalid scheduled rule order");
            previous = id;
        }
        long expected = ids.size() == limit ? previous : value.getHorizon();
        if (value.getLastVisited() != expected) throw invalid("Invalid quality schedule progress");
        int offset = 0;
        var rows = new ArrayList<ScheduledRule>(value.getRowsCount());
        for (var entry : value.getRowsList()) {
            var row = entry.getRule();
            while (offset < ids.size() && ids.get(offset) < row.getRuleId()) offset++;
            if (offset == ids.size() || ids.get(offset++) != row.getRuleId()
                    || !row.hasSchedule() || !row.hasCreatedAt() || entry.getTableUuid().size() != 16
                    || entry.getCatalogRevision() <= 0) {
                throw invalid("Unobserved or incomplete scheduled rule");
            }
            var bytes = entry.getTableUuid().asReadOnlyByteBuffer();
            var scope = new Scope(entry.getTenant(), entry.getPrincipal(), value.getAuthorizationRevision(),
                    entry.getCatalog(), entry.getCatalogIncarnation(), entry.getSchema(), entry.getTable(),
                    new UUID(bytes.getLong(), bytes.getLong()));
            rows.add(new ScheduledRule(scope, entry.getCatalogRevision(),
                    QualityRuleAuthorityClient.decodeRule(row, at)));
        }
        return new Page(value.getHorizon(), expected, ids, rows, expires);
    }
}
