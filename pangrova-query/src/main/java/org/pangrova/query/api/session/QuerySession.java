package org.pangrova.query.api.session;

import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SnapshotRange;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.observability.api.tracing.ExecutionTraceContext;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Immutable engine query session. Carries an authenticated actor, an optional exact
 * issued query lifetime, provider-owned correlation and trusted source selectors.
 * Client properties never grant authority or set trusted internal-execution state.
 * Copies borrow the same authority and trace snapshot; they do not close either.
 * Construction requires explicit correlation and never discovers a provider.
 */
@org.pangrova.common.api.annotation.Experimental
public record QuerySession(
        String queryId,
        Map<String, String> sessionProperties,
        UserIdentity userIdentity,
        String tenantId,
        Optional<ConnectorQueryAuthority> queryAuthority,
        ExecutionTraceContext traceContext,
        SourceSelection sourceSelection,
        Map<String, SnapshotRange> sourceIncrementalRanges,
        boolean internalMaterializationExecution,
        OptionalLong publicationRevision,
        Optional<SnapshotReadFence> snapshotReadFence,
        Optional<StageImportWritePermit> stageImportWrite,
        Optional<SqlSessionAdmission> sqlSessionAdmission,
        @com.fasterxml.jackson.annotation.JsonIgnore Optional<StatementAuthorityBinding> boundStatementAuthority
) {

    public QuerySession(String queryId, Map<String, String> sessionProperties, UserIdentity userIdentity,
            String tenantId, Optional<ConnectorQueryAuthority> queryAuthority, ExecutionTraceContext traceContext,
            SourceSelection sourceSelection, Map<String, SnapshotRange> sourceIncrementalRanges,
            boolean internalMaterializationExecution, OptionalLong publicationRevision,
            Optional<SnapshotReadFence> snapshotReadFence, Optional<StageImportWritePermit> stageImportWrite,
            Optional<SqlSessionAdmission> sqlSessionAdmission) {
        this(queryId, sessionProperties, userIdentity, tenantId, queryAuthority, traceContext, sourceSelection,
                sourceIncrementalRanges, internalMaterializationExecution, publicationRevision, snapshotReadFence,
                stageImportWrite, sqlSessionAdmission, Optional.empty());
    }

    public QuerySession {
        checkNotNull(queryId, "queryId must not be null");
        sessionProperties = sessionProperties == null ? Map.of() : Map.copyOf(sessionProperties);
        sourceSelection = checkNotNull(sourceSelection, "sourceSelection");
        var sourceSnapshots = sourceSelection.snapshots();
        if (!sourceSelection.emptySources().isEmpty() && (!internalMaterializationExecution
                || queryAuthority.isEmpty() || !sourceSelection.discoveries().isEmpty())) {
            throw new IllegalArgumentException("Empty source selectors require an admitted materialization");
        }
        if (!sourceSelection.discoveries().isEmpty() && queryAuthority.isEmpty()) {
            throw new IllegalArgumentException("Observed source references require an admitted query");
        }
        sourceIncrementalRanges = sourceIncrementalRanges == null
                ? Map.of() : Map.copyOf(sourceIncrementalRanges);
        for (String table : sourceIncrementalRanges.keySet()) {
            if (sourceSnapshots.containsKey(table) || sourceSelection.emptySources().containsKey(table)) {
                throw new IllegalArgumentException(
                        "A source cannot bind both an exact snapshot and an incremental range: " + table);
            }
        }
        queryAuthority = checkNotNull(queryAuthority, "queryAuthority must not be null");
        traceContext = checkNotNull(traceContext, "traceContext must not be null");
        publicationRevision = checkNotNull(publicationRevision, "publicationRevision");
        snapshotReadFence = checkNotNull(snapshotReadFence, "snapshotReadFence");
        stageImportWrite = checkNotNull(stageImportWrite, "stageImportWrite");
        sqlSessionAdmission = checkNotNull(sqlSessionAdmission, "sqlSessionAdmission");
        boundStatementAuthority = boundStatementAuthority == null
                ? Optional.empty() : boundStatementAuthority;
        if (boundStatementAuthority.isPresent()) {
            var authority = boundStatementAuthority.orElseThrow();
            if (authority instanceof SqlSessionAdmission || sqlSessionAdmission.isPresent()
                    || authority instanceof RetainedFileAuthority && internalMaterializationExecution
                    || stageImportWrite.isPresent() || snapshotReadFence.isPresent()
                    || userIdentity == null || !authority.queryId().equals(queryId)
                    || !authority.tenantId().equals(tenantId) || !authority.principal().equals(userIdentity.principal())) {
                throw new IllegalArgumentException("Authority differs from the original statement");
            }
        }
        validateSqlSessionAdmission(sqlSessionAdmission, queryId, tenantId, userIdentity, sessionProperties,
                internalMaterializationExecution, stageImportWrite.isPresent(), snapshotReadFence.isPresent());
        if (stageImportWrite.isPresent() && (internalMaterializationExecution || snapshotReadFence.isPresent()
                || !queryId.equals(stageImportWrite.orElseThrow().childExecutionId()))) {
            throw new IllegalArgumentException("Stage child permit differs from the exact query identity");
        }
        if (snapshotReadFence.isPresent()) {
            var fence = snapshotReadFence.orElseThrow();
            if (queryAuthority.isEmpty() || !fence.matchesSelectors(sourceSnapshots)
                    || !sourceIncrementalRanges.isEmpty() || internalMaterializationExecution) {
                throw new IllegalArgumentException("Snapshot read fence differs from its issued source selectors");
            }
        }
        if (publicationRevision.isPresent() && (publicationRevision.getAsLong() < 0 || queryAuthority.isEmpty())) {
            throw new IllegalArgumentException("Publication revision requires a valid admitted query");
        }
        queryAuthority.ifPresent(authority -> {
            if (!queryId.equals(authority.queryId())) {
                throw new IllegalArgumentException("Session queryId differs from its issued authority");
            }
        });
    }

    private static void validateSqlSessionAdmission(Optional<SqlSessionAdmission> admission, String queryId,
            String tenantId, UserIdentity userIdentity, Map<String, String> properties,
            boolean internalExecution, boolean stageWrite, boolean snapshotFence) {
        if (admission.isEmpty()) return;
        if (internalExecution || stageWrite || snapshotFence) {
            throw new IllegalArgumentException("SQL client sessions cannot carry internal execution authority");
        }
        admission.orElseThrow().requireContext(queryId, tenantId,
                userIdentity == null ? null : userIdentity.principal(), properties);
    }

    /** Server-owned snapshot IDs, named reference observations and exact empty-state identities. */
    public record SourceSelection(Map<String, Long> snapshots,
            Map<QualifiedTableName, ConnectorReadDiscovery> discoveries, Map<String, String> emptySources) {
        public SourceSelection {
            snapshots = Map.copyOf(snapshots);
            discoveries = Map.copyOf(discoveries);
            emptySources = Map.copyOf(emptySources);
            for (var entry : emptySources.entrySet()) {
                if (entry.getKey().isBlank() || entry.getValue().isBlank() || snapshots.containsKey(entry.getKey())) {
                    throw new IllegalArgumentException("Invalid or conflicting empty source selector");
                }
            }
        }
    }

    /** Exact versions used by planning, split enumeration and dispatch. */
    public Map<String, Long> sourceSnapshots() {
        return sourceSelection.snapshots();
    }

    /** Connector evidence for one source selected by an immutable ordinary query, never a row cursor. */
    public record RetainedReadSelection(long snapshot, String sourceIdentity, String catalogSha256) {
        public RetainedReadSelection {
            validate(snapshot, sourceIdentity, catalogSha256);
        }

        private static void validate(long snapshot, String sourceIdentity, String catalogSha256) {
            if (snapshot <= 0 || sourceIdentity == null || sourceIdentity.isBlank()
                    || catalogSha256 == null || !catalogSha256.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException("Invalid retained read selection");
            }
        }
    }

    /**
     * One immutable plan and its exact source set. The five original fields are the canonical first source
     * and plan digest; scalar wire bytes stay unchanged. Extra members cannot replace or duplicate that source.
     */
    public record SnapshotReadFence(String source, long snapshot, String sourceIdentity,
            String catalogSha256, String planSha256,
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
            Map<String, RetainedReadSelection> additionalSources) {
        private static final int MAX_SOURCES = 16;

        public SnapshotReadFence {
            if (source == null || source.isBlank() || planSha256 == null || !planSha256.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException("Invalid immutable snapshot read fence");
            }
            RetainedReadSelection.validate(snapshot, sourceIdentity, catalogSha256);
            var canonical = new java.util.TreeMap<String, RetainedReadSelection>(
                    org.pangrova.common.text.Utf8Order::compareUnsigned);
            if (additionalSources != null) {
                if (additionalSources.size() >= MAX_SOURCES) {
                    throw new IllegalArgumentException("Retained source set exceeds its bound");
                }
                canonical.putAll(Map.copyOf(additionalSources));
            }
            additionalSources = java.util.Collections.unmodifiableSortedMap(canonical);
            if (additionalSources.keySet().stream().anyMatch(key ->
                    key.isBlank() || org.pangrova.common.text.Utf8Order.compareUnsigned(source, key) >= 0)) {
                throw new IllegalArgumentException("Retained source set is not canonical");
            }
        }

        public SnapshotReadFence(String source, long snapshot, String sourceIdentity,
                String catalogSha256, String planSha256) {
            this(source, snapshot, sourceIdentity, catalogSha256, planSha256, Map.of());
        }

        /** Builds the same immutable fence regardless of encounter order. No source is implicitly admitted. */
        public static SnapshotReadFence forSources(Map<String, RetainedReadSelection> sources, String planSha256) {
            if (sources.isEmpty() || sources.size() > MAX_SOURCES) {
                throw new IllegalArgumentException("Invalid retained source count");
            }
            var ordered = new java.util.TreeMap<String, RetainedReadSelection>(
                    org.pangrova.common.text.Utf8Order::compareUnsigned);
            ordered.putAll(Map.copyOf(sources));
            var entry = ordered.pollFirstEntry();
            var first = entry.getValue();
            return new SnapshotReadFence(entry.getKey(), first.snapshot(), first.sourceIdentity(),
                    first.catalogSha256(), planSha256, ordered);
        }

        public int sourceCount() { return 1 + additionalSources.size(); }

        /** Selects only an explicitly enrolled source; there is no scalar fallback. */
        public RetainedReadSelection requireSource(String name) {
            if (source.equals(name)) return new RetainedReadSelection(snapshot, sourceIdentity, catalogSha256);
            var selected = additionalSources.get(name);
            if (selected == null) throw new IllegalStateException("Unexpected retained source in immutable read plan");
            return selected;
        }

        private boolean matchesSelectors(Map<String, Long> selectors) {
            return selectors.size() == sourceCount() && Objects.equals(selectors.get(source), snapshot)
                    && additionalSources.entrySet().stream().allMatch(entry ->
                            Objects.equals(selectors.get(entry.getKey()), entry.getValue().snapshot()));
        }
    }

    /** Installs the owner-resolved frozen SQL configuration before execution authority is issued. */
    public QuerySession withSqlSessionAdmission(SqlSessionAdmission admitted) {
        if (sqlSessionAdmission.isPresent() || boundStatementAuthority.isPresent() || queryAuthority.isPresent()) {
            throw new IllegalStateException("SQL session can be admitted only once before query execution");
        }
        return new QuerySession(queryId, admitted.effectiveProperties(), userIdentity, tenantId, queryAuthority,
                traceContext, sourceSelection, sourceIncrementalRanges, internalMaterializationExecution,
                publicationRevision, snapshotReadFence, stageImportWrite, Optional.of(admitted), boundStatementAuthority);
    }

    /** A separately authenticated, ordinary FILE request. The issuer validates its actual accepted original. */
    public interface RetainedFileAuthority extends StatementAuthorityBinding {}

    public Optional<RetainedFileAuthority> retainedFileAuthority() {
        return boundStatementAuthority.filter(RetainedFileAuthority.class::isInstance)
                .map(RetainedFileAuthority.class::cast);
    }

    public Optional<StatementAuthorityBinding> maintenanceStatementAuthority() {
        return boundStatementAuthority.filter(value -> !(value instanceof RetainedFileAuthority));
    }

    public QuerySession withRetainedFileAuthority(RetainedFileAuthority authority) {
        return withBoundAuthority(authority);
    }

    /** Only an internal scheduler binds this after the original durable acceptance. */
    public QuerySession withMaintenanceStatementAuthority(StatementAuthorityBinding authority) {
        if (authority instanceof RetainedFileAuthority) {
            throw new IllegalArgumentException("A retained FILE request cannot authorize scheduled work");
        }
        return withBoundAuthority(authority);
    }

    private QuerySession withBoundAuthority(StatementAuthorityBinding authority) {
        if (boundStatementAuthority.isPresent() || sqlSessionAdmission.isPresent()
                || queryAuthority.isPresent()) {
            throw new IllegalStateException("Original statement authority is already selected");
        }
        return new QuerySession(queryId, sessionProperties, userIdentity, tenantId, queryAuthority, traceContext,
                sourceSelection, sourceIncrementalRanges, internalMaterializationExecution, publicationRevision,
                snapshotReadFence, stageImportWrite, sqlSessionAdmission, Optional.of(authority));
    }

    public Optional<StatementAuthorityBinding> originalStatementAuthority() {
        return sqlSessionAdmission.<StatementAuthorityBinding>map(value -> value).or(() -> boundStatementAuthority);
    }

    /** Binds the admitted server-authored read to the actual ordinary compilation and split authority. */
    public QuerySession withSnapshotReadFence(SnapshotReadFence fence) {
        if (snapshotReadFence.isPresent() && !snapshotReadFence.orElseThrow().equals(fence)) {
            throw new IllegalStateException("Snapshot read fence cannot be replaced");
        }
        return new QuerySession(queryId, sessionProperties, userIdentity, tenantId,
                queryAuthority, traceContext, sourceSelection, sourceIncrementalRanges,
                internalMaterializationExecution, publicationRevision, Optional.of(fence), stageImportWrite,
                sqlSessionAdmission, boundStatementAuthority);
    }

    /** Replaces trace context without weakening trusted execution state. */
    public QuerySession withTraceContext(ExecutionTraceContext context) {
        return new QuerySession(
                queryId, sessionProperties, userIdentity, tenantId, queryAuthority, context,
                sourceSelection, sourceIncrementalRanges, internalMaterializationExecution,
                publicationRevision, snapshotReadFence, stageImportWrite,
                sqlSessionAdmission, boundStatementAuthority);
    }

    /**
     * Replaces session properties while preserving trusted engine state.
     *
     * <p>Source selectors and the internal-execution marker are kernel-issued;
     * rebuilding a session for property enrichment must never drop them.</p>
     *
     * @param properties replacement session properties
     * @return copy carrying the same trusted state
     */
    public QuerySession withSessionProperties(Map<String, String> properties) {
        return new QuerySession(queryId, properties, userIdentity, tenantId,
                queryAuthority, traceContext, sourceSelection, sourceIncrementalRanges,
                internalMaterializationExecution, publicationRevision, snapshotReadFence, stageImportWrite,
                sqlSessionAdmission, boundStatementAuthority);
    }

    /** Replaces the resolved tenant, dropping any revision for a different tenant. */
    public QuerySession withTenantId(String resolvedTenantId) {
        if ((!sourceSelection.discoveries().isEmpty() || snapshotReadFence.isPresent()
                || stageImportWrite.isPresent() || sqlSessionAdmission.isPresent() || boundStatementAuthority.isPresent())
                && !Objects.equals(tenantId, resolvedTenantId)) {
            throw new IllegalStateException("Trusted query cannot change its admitted tenant");
        }
        return new QuerySession(queryId, sessionProperties, userIdentity, resolvedTenantId,
                queryAuthority, traceContext, sourceSelection, sourceIncrementalRanges,
                internalMaterializationExecution, Objects.equals(tenantId, resolvedTenantId)
                        ? publicationRevision : OptionalLong.empty(), snapshotReadFence, stageImportWrite,
                sqlSessionAdmission, boundStatementAuthority);
    }

    /** Binds the tenant publication revision returned by execution admission. */
    public QuerySession withPublicationRevision(OptionalLong revision) {
        return new QuerySession(queryId, sessionProperties, userIdentity, tenantId,
                queryAuthority, traceContext, sourceSelection, sourceIncrementalRanges,
                internalMaterializationExecution, revision, snapshotReadFence, stageImportWrite, sqlSessionAdmission, boundStatementAuthority);
    }

    /** Binds the actual engine-owned query lifetime without altering the authenticated actor. */
    public QuerySession withQueryAuthority(ConnectorQueryAuthority authority) {
        if (queryAuthority.isPresent() && queryAuthority.orElseThrow() != authority) {
            throw new IllegalStateException("Session already belongs to another query lifetime");
        }
        return new QuerySession(queryId, sessionProperties, userIdentity, tenantId,
                Optional.of(authority), traceContext, sourceSelection, sourceIncrementalRanges,
                internalMaterializationExecution, publicationRevision, snapshotReadFence, stageImportWrite,
                sqlSessionAdmission, boundStatementAuthority);
    }

    /**
     * Returns a copy with a different queryId, preserving all other fields.
     */
    public QuerySession withQueryId(String newQueryId) {
        if ((queryAuthority.isPresent() || sqlSessionAdmission.isPresent() || boundStatementAuthority.isPresent()) && !queryId.equals(newQueryId)) {
            throw new IllegalStateException("An admitted session cannot change its query identity");
        }
        return new QuerySession(newQueryId, sessionProperties, userIdentity, tenantId, queryAuthority,
                traceContext, sourceSelection, sourceIncrementalRanges,
                internalMaterializationExecution, publicationRevision, snapshotReadFence, stageImportWrite,
                sqlSessionAdmission, boundStatementAuthority);
    }

    /**
     * Binds exact source snapshots resolved by the materialization kernel.
     *
     * <p>These selectors never come from client session properties: they are
     * derived from the attempt's pinned source vector, so execution reads the
     * same immutable snapshots that were planned and held.</p>
     *
     * @param snapshots canonical {@code catalog.schema.table} to snapshot id
     * @return copy carrying the trusted selectors
     */
    public QuerySession withSourceSnapshots(Map<String, Long> snapshots) {
        return withSourceSelection(new SourceSelection(snapshots, Map.of(), Map.of()));
    }

    /** Retains query-local discovery handles for named SQL read sources. */
    public QuerySession withSourceSelection(SourceSelection selection) {
        if (!sourceSelection.emptySources().isEmpty() && !selection.equals(sourceSelection)) {
            throw new IllegalStateException("Cannot replace an admitted empty source selection");
        }
        return new QuerySession(queryId, sessionProperties, userIdentity, tenantId,
                queryAuthority, traceContext, selection, sourceIncrementalRanges,
                internalMaterializationExecution, publicationRevision, snapshotReadFence, stageImportWrite,
                sqlSessionAdmission, boundStatementAuthority);
    }

    /**
     * Binds incremental snapshot ranges resolved from SQL or a materialization refresh plan.
     *
     * <p>Like exact source snapshots, these selectors are resolved by the engine
     * and never originate from client session properties. A source bound here
     * reads only {@code (fromExclusive, toInclusive]}, which is what makes an
     * append-only refresh read the appended delta rather than the whole table.</p>
     *
     * @param ranges canonical {@code catalog.schema.table} to snapshot range
     * @return copy carrying the trusted selectors
     */
    public QuerySession withSourceIncrementalRanges(Map<String, SnapshotRange> ranges) {
        return new QuerySession(queryId, sessionProperties, userIdentity, tenantId,
                queryAuthority, traceContext, sourceSelection, ranges,
                internalMaterializationExecution, publicationRevision, snapshotReadFence, stageImportWrite,
                sqlSessionAdmission, boundStatementAuthority);
    }

    /** Binds the durable definer identity under which kernel-authored execution runs. */
    public QuerySession withUserIdentity(UserIdentity identity) {
        if ((!sourceSelection.discoveries().isEmpty() || snapshotReadFence.isPresent()
                || stageImportWrite.isPresent() || sqlSessionAdmission.isPresent() || boundStatementAuthority.isPresent())
                && !Objects.equals(userIdentity, identity)) {
            throw new IllegalStateException("Trusted query cannot change its admitted actor");
        }
        return new QuerySession(queryId, sessionProperties,
                checkNotNull(identity, "identity must not be null"), tenantId, queryAuthority,
                traceContext, sourceSelection, sourceIncrementalRanges,
                internalMaterializationExecution, publicationRevision, snapshotReadFence, stageImportWrite,
                sqlSessionAdmission, boundStatementAuthority);
    }

    /**
     * Marks this query as kernel-authored materialization execution.
     *
     * <p>Only the materialization kernel sets this after validating the write
     * capability for the attempt. It lets the fenced candidate and its pinned
     * base generation pass the planner and access-control reserved-name guards;
     * it never widens authority for ordinary client SQL, and it is not
     * derivable from client session properties.</p>
     *
     * @return copy carrying the trusted internal-execution marker
     */
    public QuerySession withInternalMaterializationExecution() {
        return new QuerySession(queryId, sessionProperties, userIdentity, tenantId,
                queryAuthority, traceContext, sourceSelection, sourceIncrementalRanges, true,
                publicationRevision, snapshotReadFence, stageImportWrite,
                sqlSessionAdmission, boundStatementAuthority);
    }

    /** Marks a kernel-authored exact Stage child before normal query admission. */
    public QuerySession withStageImportWrite(StageImportWritePermit permit) {
        if (stageImportWrite.isPresent() || queryAuthority.isPresent() || snapshotReadFence.isPresent()) {
            throw new IllegalStateException("Stage permit must bind a fresh internal child before admission");
        }
        return new QuerySession(queryId, sessionProperties, userIdentity, tenantId, queryAuthority, traceContext,
                sourceSelection, sourceIncrementalRanges, internalMaterializationExecution, publicationRevision,
                snapshotReadFence, Optional.of(permit), sqlSessionAdmission, boundStatementAuthority);
    }
}
