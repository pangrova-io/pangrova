package org.pangrova.coordinator.materialization;

import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;

import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits;
import java.util.Optional;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.port.PhysicalGenerationStore;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.security.api.identity.UserIdentity;

/**
 * Connector-backed physical generation lifecycle for garbage collection.
 *
 * <p>The store runs as the internal GC principal in the candidate table's
 * catalog and schema. Both operations are idempotent; a connector failure is
 * surfaced so the collector records the failed ledger attempt for retry.</p>
 */
public final class CoordinatorPhysicalGenerationStore implements PhysicalGenerationStore {
    private final ExecutionTraceContextFactory traceContexts;

    private static final String PRINCIPAL = "system:materialization-gc";

    private final CatalogRegistry catalogs;
    private final Optional<NativeMaterializationCommits> commits;

    public CoordinatorPhysicalGenerationStore(CatalogRegistry catalogs, ExecutionTraceContextFactory traceContexts) {
        this(catalogs, traceContexts, Optional.empty());
    }

    /** Production GC uses the original committed generation evidence and exact connector owner. */
    public CoordinatorPhysicalGenerationStore(CatalogRegistry catalogs, ExecutionTraceContextFactory traceContexts,
            NativeMaterializationCommits commits) {
        this(catalogs, traceContexts, Optional.of(commits));
    }

    private CoordinatorPhysicalGenerationStore(CatalogRegistry catalogs, ExecutionTraceContextFactory traceContexts,
            Optional<NativeMaterializationCommits> commits) {
        this.traceContexts = java.util.Objects.requireNonNull(traceContexts, "traceContexts");
        this.catalogs = java.util.Objects.requireNonNull(catalogs, "catalogs");
        this.commits = java.util.Objects.requireNonNull(commits, "commits");
    }

    @Override
    public void drop(Generation generation) {
        // The locked no-reader GC recheck precedes the existing connector retirement.
        // Only after logical retirement succeeds may the immutable output owner release;
        // failure of DROP must leave its existing retained publication held.
        var output = commits.flatMap(store -> store.generationOutput(generation));
        drop(generation.object(), generation.physicalTable());
        output.ifPresent(receipt -> new CoordinatorGenerationOutputRetention(catalogs).release(generation, receipt));
    }

    @Override
    public boolean exists(MaterializationId object, PhysicalTableRef table) {
        ConnectorSession session = session(object, table);
        ConnectorTableHandle handle = metadata(table, session)
                .getTableHandle(session, tableName(table));
        return handle != null;
    }

    @Override
    public void drop(MaterializationId object, PhysicalTableRef table) {
        ConnectorSession session = session(object, table);
        ConnectorMetadata metadata = metadata(table, session);
        ConnectorTableHandle handle = metadata.getTableHandle(session, tableName(table));
        if (handle != null) {
            metadata.dropTable(session, handle);
        }
    }

    private ConnectorMetadata metadata(PhysicalTableRef table, ConnectorSession session) {
        return catalogs.getCatalog(table.catalog()).getMetadata(session);
    }

    private ConnectorSession session(MaterializationId object, PhysicalTableRef table) {
        QuerySession context = new QuerySession(
                "mat-gc-" + UUID.randomUUID(),
                Map.of("catalog", table.catalog(), "schema", table.schema()),
                new UserIdentity(PRINCIPAL, Set.of(), Map.of(), Instant.now()),
                object.tenant().value(), java.util.Optional.empty(), traceContexts.capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        return SessionContextConverter.toConnectorSession(
                context, table.catalog(), table.schema());
    }

    private static SchemaTableName tableName(PhysicalTableRef table) {
        return new SchemaTableName(table.schema(), table.table());
    }
}
