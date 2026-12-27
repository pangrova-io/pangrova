package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.statement.dml.DmlExpressionEvaluator;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.parser.api.ast.statement.AlterCatalogStatement;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogConfigPublication;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

/** Alter a visible serving catalog only on the SQL session's original authenticated execution. */
record MetaAlterCatalogTask(CoordinatorMetaCatalogAuthority authority, MetaCatalogDeploymentProjection projection)
        implements MetadataTask<AlterCatalogStatement> {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @Override
    public StatementResult execute(AlterCatalogStatement statement, StatementExecutionContext context) {
        var session = context.session();
        var selection = session.sqlSessionAdmission().orElseThrow(
                () -> new SecurityException("ALTER CATALOG requires an authenticated SQL session"));
        var binding = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(selection);
        var state = context.stateMachine();
        var admitted = state.journalEvent(QueryState.QUEUED, () -> {
            throw new IllegalStateException("Missing initial catalog DDL event");
        });
        if (!context.queryId().equals(selection.queryId()) || !context.queryId().equals(session.queryId())
                || !binding.owner().anchor().equals(state.journalGrant())
                || !binding.acceptanceSha256().equals(state.journalAcceptanceSha256(admitted))
                || !binding.subject().tenant().equals(session.tenantId())
                || !binding.subject().principal().equals(session.userIdentity().principal())) {
            throw new SecurityException("Catalog alteration differs from its original execution");
        }
        var access = authority.requireAlter(session.userIdentity(), statement.name());
        if (!session.tenantId().equals(access.tenant())) throw new SecurityException("Catalog tenant changed");
        var snapshot = access.catalog(statement.name()).orElseThrow();
        projection.requireCurrent(session.tenantId(), List.of(snapshot));
        var runtime = access.runtime();
        var end = MetaCallDeadline.absoluteAfter(TIMEOUT);
        var deadline = earliest(end, binding.admissionExpiry(), binding.owner().anchor().expiresAt());
        var workflow = MetaCallDeadline.start(deadline, TIMEOUT);
        var request = new CatalogConfigPublication.Request(session.tenantId(), binding.subject().principal(),
                binding.owner(), deadline, workflow, draft -> {
                    access.requireLive();
                    state.journalAcceptanceSha256(admitted);
                    return CoordinatorMetaSqlSessionAdmission.attestCatalog(selection, runtime.sourceIssuerAuthority(),
                            draft, deadline, workflow);
                });
        try {
            runtime.catalogWriter().alter(projection, statement.name(), snapshot.descriptorSha256(),
                    DmlExpressionEvaluator.convertProperties(statement.properties()), request,
                    runtime.sourceCatalogAuthority(), runtime.catalogConfigProviderAuthority());
        } catch (IOException failure) {
            throw new CatalogBackendException("Catalog configuration publication was not confirmed", failure);
        }
        return new StatementResult(List.of(), List.of(), null, StatementCategory.DDL);
    }

    private static Instant earliest(Instant end, Instant admission, Instant owner) {
        var bound = end.isBefore(admission) ? end : admission;
        return bound.isBefore(owner) ? bound : owner;
    }
}
