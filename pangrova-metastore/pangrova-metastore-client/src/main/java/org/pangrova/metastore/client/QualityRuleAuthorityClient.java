package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.QualityRuleObservation;
import org.pangrova.protocol.meta.v1.QualityRulesObservation;
import org.pangrova.protocol.meta.v1.ReadQualityRulesRequest;
import org.pangrova.protocol.meta.v1.ReadQualityRulesResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMissing;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;

/** Authenticated control operations for caller-owned rules on managed tables. */
@Internal
public final class QualityRuleAuthorityClient {
    private static final int MAX_FRAME = 64 * 1024;
    private static final MethodDescriptor<ReadQualityRulesRequest, ReadQualityRulesResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadQualityRulesMethod(),
                    ReadQualityRulesResponse.parser(), 1024 * 1024);
    private final Channel channel;
    private final ReadRoute route;
    private final String localCertificate;

    QualityRuleAuthorityClient(Channel channel, MetaRoute route, String localCertificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.localCertificate = localCertificate;
        digestBytes(localCertificate);
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw new IllegalArgumentException("Invalid quality rule source route");
        }
    }

    /** Catalog incarnation and native table UUID survive a rename. The attested name must still be current. */
    public record Scope(String tenant, String principal, long authorizationRevision, String catalog,
            String catalogIncarnation, String schema, String table, UUID tableUuid) {
        public Scope {
            for (String field : new String[] {tenant, catalog, catalogIncarnation, schema, table}) {
                QualityRuleIntentCodec.identifier(field, 256);
            }
            QualityRuleIntentCodec.field(principal, 512);
            if (authorizationRevision <= 0 || new UUID(0, 0).equals(Objects.requireNonNull(tableUuid))) {
                throw new IllegalArgumentException("Missing quality rule target or authorization revision");
            }
        }
    }

    public enum Severity {
        INFO(1), WARNING(2), ERROR(3);

        final int tag;

        Severity(int tag) { this.tag = tag; }
    }

    public sealed interface Action permits Create, Drop {
        String name();
        int tag();
    }

    public record Create(String name, String expression, Severity severity, Optional<String> message,
            Optional<String> schedule) implements Action {
        public Create {
            QualityRuleIntentCodec.name(name);
            QualityRuleIntentCodec.expression(expression);
            Objects.requireNonNull(severity);
            message.ifPresent(value -> QualityRuleIntentCodec.field(value, 1024));
            schedule.ifPresent(value -> QualityRuleIntentCodec.field(value, 128));
        }
        @Override public int tag() { return 1; }
    }

    public record Drop(String name, long ruleId) implements Action {
        public Drop {
            QualityRuleIntentCodec.name(name);
            if (ruleId <= 0) throw new IllegalArgumentException("Missing original quality rule ID");
        }
        @Override public int tag() { return 2; }
    }

    public record Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, Scope scope, Action action) {
        public Intent {
            Objects.requireNonNull(owner);
            digestBytes(acceptanceSha256);
            Objects.requireNonNull(scope);
            Objects.requireNonNull(action);
        }

        public String statementSha256() {
            return QualityRuleIntentCodec.statementSha256(this);
        }
    }

    public sealed interface MutationResult permits Committed, Unavailable {}

    public sealed interface ResolutionResult permits Missing, Committed, Unavailable {}

    public record Unavailable(SourceAuthorityUnavailable.Reason reason)
            implements MutationResult, ResolutionResult, ReadResult, IdentityResult {}

    public record Missing(SourceAuthorityMissing observation) implements ResolutionResult {
        public Missing {
            observation = MetaWireCodec.snapshot(observation, SourceAuthorityMissing.parser());
        }
        @Override public SourceAuthorityMissing observation() { return observation.toBuilder().build(); }
    }

    public record Committed(SourceAuthorityMutationReceipt receipt) implements MutationResult, ResolutionResult {
        public Committed {
            receipt = MetaWireCodec.snapshot(receipt, SourceAuthorityMutationReceipt.parser());
        }
        @Override public SourceAuthorityMutationReceipt receipt() { return receipt.toBuilder().build(); }
    }

    public sealed interface IdentityResult permits TableIdentity, Unavailable {}

    public record TableIdentity(Scope scope, Instant expiresAt) implements IdentityResult {}

    /** Resolve a table by its attested name. The caller supplies no UUID, page limit or cursor. */
    public IdentityResult resolveTable(String tenant, String principal, long authorizationRevision,
            String catalog, String incarnation, long catalogRevision, String schema, String table,
            Instant deadline, MetaCallDeadline workflow) {
        for (String field : new String[]{tenant, catalog, incarnation, schema, table}) {
            QualityRuleIntentCodec.identifier(field, 256);
        }
        QualityRuleIntentCodec.field(principal, 512);
        if (authorizationRevision <= 0 || catalogRevision <= 0) {
            throw new IllegalArgumentException("Missing expected table authorization or catalog revision");
        }
        workflow.limit(deadline);
        var request = ReadQualityRulesRequest.newBuilder().setRoute(route).setResolveTableIdentity(true)
                .setTenant(tenant).setPrincipal(principal).setCatalog(catalog).setCatalogIncarnation(incarnation)
                .setSchema(schema).setTable(table).setCatalogRevision(catalogRevision)
                .setExpectedAuthorizationRevision(authorizationRevision)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var result = MetaClient.unary(channel, READ, request, MAX_FRAME, workflow);
        if (result.hasUnavailable()) {
            return new Unavailable(SourceAuthorityChecks.requireReason(result.getUnavailable()));
        }
        var observed = result.getObservation();
        requireScope(request, observed);
        if (observed.getTableUuid().size() != 16 || observed.getRowsCount() != 0
                || observed.hasNextName() || observed.getRuleRevision() != 0) {
            throw invalid("Unexpected quality table identity response");
        }
        var bytes = observed.getTableUuid().asReadOnlyByteBuffer();
        var uuid = new UUID(bytes.getLong(), bytes.getLong());
        if (uuid.equals(new UUID(0, 0))) throw invalid("Missing stable table identity");
        var at = ReadObservationChecks.requireReadCut(route, observed.getRoute(), observed.getApplied(),
                observed.getObservedAt(), deadline);
        var expiry = ReadObservationChecks.requireExpiry(at, observed.getObservationExpiresAt(), deadline,
                "Invalid quality identity observation expiry");
        workflow.limit(expiry);
        return new TableIdentity(new Scope(tenant, principal, authorizationRevision, catalog, incarnation,
                schema, table, uuid), expiry);
    }

    public sealed interface ReadResult permits Page, Unavailable {}

    public record Cursor(String afterName, long ruleRevision) {
        public Cursor {
            QualityRuleIntentCodec.name(afterName);
            if (ruleRevision <= 0) throw new IllegalArgumentException("Missing original quality page revision");
        }
    }

    public record Rule(long ruleId, Create definition, Instant createdAt) {}

    public record Page(long ruleRevision, List<Rule> rows, Optional<Cursor> next, Instant expiresAt)
            implements ReadResult {
        public Page {
            rows = List.copyOf(rows);
        }
    }

    /** Read one caller-owned page on the original catalog and table binding within the same statement budget. */
    public ReadResult read(Scope scope, long catalogRevision, Optional<Cursor> after, int limit,
            Instant absoluteDeadline, MetaCallDeadline workflow) {
        return select(scope, catalogRevision, after, limit, Optional.empty(), absoluteDeadline, workflow);
    }

    /** Read only the caller's name index. An authorized miss returns an empty page. */
    public ReadResult find(Scope scope, long catalogRevision, String name, Instant absoluteDeadline,
            MetaCallDeadline workflow) {
        QualityRuleIntentCodec.name(name);
        return select(scope, catalogRevision, Optional.empty(), 1, Optional.of(name), absoluteDeadline, workflow);
    }

    private ReadResult select(Scope scope, long catalogRevision, Optional<Cursor> after, int limit,
            Optional<String> name, Instant absoluteDeadline, MetaCallDeadline workflow) {
        if (catalogRevision <= 0 || limit < 1 || limit > 64) {
            throw new IllegalArgumentException("Invalid catalog revision or quality page size");
        }
        workflow.limit(absoluteDeadline);
        var builder = selection(route, scope, catalogRevision, limit, absoluteDeadline);
        name.ifPresent(builder::setExactName);
        after.ifPresent(cursor -> builder.setAfterName(cursor.afterName())
                .setExpectedRuleRevision(cursor.ruleRevision()));
        var request = builder.build();
        var result = MetaClient.unary(channel, READ, request, MAX_FRAME, workflow);
        if (result.hasUnavailable()) {
            return new Unavailable(SourceAuthorityChecks.requireReason(result.getUnavailable()));
        }
        var page = result.getObservation();
        requireScope(request, page);
        var at = ReadObservationChecks.requireReadCut(route, page.getRoute(), page.getApplied(),
                page.getObservedAt(), absoluteDeadline);
        var expiry = ReadObservationChecks.requireExpiry(at, page.getObservationExpiresAt(), absoluteDeadline,
                "Invalid quality rule observation expiry");
        try {
            var value = decode(request, page, at, expiry);
            workflow.limit(expiry);
            return value;
        } catch (IllegalArgumentException malformed) {
            throw invalid("Malformed quality rule page");
        }
    }

    static ReadQualityRulesRequest.Builder selection(ReadRoute route, Scope scope, long catalogRevision,
            int limit, Instant absoluteDeadline) {
        var uuid = scope.tableUuid();
        return ReadQualityRulesRequest.newBuilder().setRoute(route)
                .setTenant(scope.tenant()).setPrincipal(scope.principal()).setCatalog(scope.catalog())
                .setCatalogIncarnation(scope.catalogIncarnation()).setCatalogRevision(catalogRevision)
                .setSchema(scope.schema()).setTable(scope.table())
                .setTableUuid(ByteString.copyFrom(ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits())
                        .putLong(uuid.getLeastSignificantBits()).array()))
                .setExpectedAuthorizationRevision(scope.authorizationRevision())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(absoluteDeadline)).setLimit(limit);
    }

    /** Read the complete table roster only for an authenticated, accepted managed write. */
    public WriteQualityRules.Roster writeRules(WriteQualityRules.Original original, Instant deadline,
            MetaCallDeadline budget) {
        if (!localCertificate.equals(original.owner().coordinatorCertificate())) {
            throw Status.PERMISSION_DENIED.asRuntimeException();
        }
        return WriteQualityRules.read(channel, route, original, deadline, budget);
    }

    private static void requireScope(ReadQualityRulesRequest request, QualityRulesObservation page) {
        if (!page.hasRoute() || !page.hasApplied() || !page.hasObservedAt() || !page.hasObservationExpiresAt()
                || !page.getTenant().equals(request.getTenant()) || !page.getPrincipal().equals(request.getPrincipal())
                || !page.getCatalog().equals(request.getCatalog())
                || !page.getCatalogIncarnation().equals(request.getCatalogIncarnation())
                || page.getCatalogRevision() != request.getCatalogRevision()
                || !page.getSchema().equals(request.getSchema()) || !page.getTable().equals(request.getTable())
                || !request.getResolveTableIdentity() && !page.getTableUuid().equals(request.getTableUuid())
                || page.getAuthorizationRevision() != request.getExpectedAuthorizationRevision()
                || request.hasExpectedRuleRevision() && request.getExpectedRuleRevision() != page.getRuleRevision()) {
            throw invalid("Changed quality rule scope or revision");
        }
    }

    private static Page decode(ReadQualityRulesRequest request, QualityRulesObservation page,
            Instant at, Instant expiry) {
        long revision = page.getRuleRevision();
        if (revision < 0 || Long.compareUnsigned(revision, page.getApplied().getIndex()) > 0
                || page.getRowsCount() > request.getLimit()
                || request.hasExactName() && (page.hasNextName() || page.getRowsCount() == 1
                        && !request.getExactName().equals(page.getRows(0).getRuleName()))
                || page.hasNextName() && page.getRowsCount() != request.getLimit()) {
            throw invalid("Invalid quality rule page");
        }
        var rows = decodeRows(page.getRowsList(), revision, request.getAfterName(), at);
        String previous = rows.isEmpty() ? request.getAfterName() : rows.get(rows.size() - 1).definition().name();
        if (page.hasNextName() && !previous.equals(page.getNextName())) {
            throw invalid("Quality rule cursor skipped the last selected name");
        }
        return new Page(revision, rows, page.hasNextName() ? Optional.of(new Cursor(previous, revision))
                : Optional.empty(), expiry);
    }

    static List<Rule> decodeRows(List<QualityRuleObservation> original, long revision, String previous, Instant at) {
        var rows = new ArrayList<Rule>(original.size());
        var ids = new HashSet<Long>();
        for (var row : original) {
            if (row.getRuleId() <= 0 || row.getRuleId() > revision || !ids.add(row.getRuleId())
                    || !row.hasCreatedAt() || Arrays.compareUnsigned(previous.getBytes(StandardCharsets.UTF_8),
                    row.getRuleNameBytes().toByteArray()) >= 0) {
                throw invalid("Invalid quality rule identity or ordering");
            }
            rows.add(decodeRule(row, at));
            previous = row.getRuleName();
        }
        return rows;
    }

    static Rule decodeRule(QualityRuleObservation row, Instant at) {
        var severity = switch (row.getSeverity()) {
            case 1 -> Severity.INFO;
            case 2 -> Severity.WARNING;
            case 3 -> Severity.ERROR;
            default -> throw invalid("Unknown quality severity");
        };
        var created = ReadObservationChecks.requireInstant(row.getCreatedAt(), "Invalid quality rule creation");
        if (created.isAfter(at) || created.getNano() % 1000 != 0) throw invalid("Invalid quality rule timestamp");
        var definition = new Create(row.getRuleName(), row.getExpression(), severity,
                row.hasMessage() ? Optional.of(row.getMessage()) : Optional.empty(),
                row.hasSchedule() ? Optional.of(row.getSchedule()) : Optional.empty());
        return new Rule(row.getRuleId(), definition, created);
    }

    /** Bind internal discovery to the original registered process and elected maintenance term. */
    public QualityScheduleReader schedules(CoordinatorProcessFence holder, long epoch) {
        return new QualityScheduleReader(channel, route, holder, epoch);
    }

    /** Write a single audit receipt. On a lost acknowledgement only a status read is allowed. */
    public QualityScheduleAudit.Receipt observeSchedule(CoordinatorProcessFence holder, long epoch,
            CurrentCoordinatorEnrollment enrollment, String tenant, UUID table, long ruleId, Instant scheduledAt,
            QualityScheduleAudit.Report report, Instant deadline, MetaCallDeadline budget) {
        if (!SourceAuthorityChecks.digestMatches(localCertificate, enrollment.getCertificateSha256())) {
            throw Status.PERMISSION_DENIED.asRuntimeException();
        }
        var original = new QualityScheduleAudit.Original(epoch, tenant, table, ruleId, scheduledAt, report);
        var request = original.request(route, holder, enrollment, deadline);
        return QualityScheduleAudit.submit(channel, original, request, deadline, budget);
    }

    private void requireChannel(Intent intent) {
        if (!localCertificate.equals(intent.owner().coordinatorCertificate())) {
            throw Status.PERMISSION_DENIED.asRuntimeException();
        }
    }

    /** Submit once. Resolve any ambiguous result using the same original intent and deadline. */
    public MutationResult mutate(Intent intent, Instant originalDeadline, MetaCallDeadline workflow) {
        requireChannel(intent);
        workflow.limit(originalDeadline);
        var request = QualityRuleIntentCodec.request(route, intent, originalDeadline);
        var reply = MetaClient.unary(channel, SourceAuthorityChecks.mutationMethod(MAX_FRAME),
                request, MAX_FRAME, workflow);
        return switch (reply.getResultCase()) {
            case RECEIPT -> new Committed(QualityRuleIntentCodec.checked(request, intent, reply.getReceipt()));
            case UNAVAILABLE -> new Unavailable(SourceAuthorityChecks.requireReason(reply.getUnavailable()));
            default -> throw invalid("Unexpected quality rule mutation result");
        };
    }

    /** Query the immutable original operation. A missing receipt cannot grant a second submission. */
    public ResolutionResult resolve(Intent intent, Instant originalDeadline, Instant statusDeadline,
            MetaCallDeadline workflow) {
        requireChannel(intent);
        workflow.limit(statusDeadline);
        var request = QualityRuleIntentCodec.request(route, intent, originalDeadline);
        var reply = MetaClient.unary(channel, SourceAuthorityChecks.resolutionMethod(MAX_FRAME),
                ResolveSourceAuthorityRequest.newBuilder().setOriginal(request)
                        .setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline)).build(), MAX_FRAME, workflow);
        return switch (reply.getResultCase()) {
            case RECEIPT -> new Committed(QualityRuleIntentCodec.checked(request, intent, reply.getReceipt()));
            case MISSING -> new Missing(
                    SourceAuthorityChecks.requireMissing(request, statusDeadline, reply.getMissing()));
            case UNAVAILABLE -> new Unavailable(SourceAuthorityChecks.requireReason(reply.getUnavailable()));
            default -> throw invalid("Absent quality rule resolution result");
        };
    }
}
