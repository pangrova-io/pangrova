package org.pangrova.coordinator.materialization;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.materialization.api.domain.Dependency;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.port.GcHistoryEntry;
import org.pangrova.materialization.api.port.RefreshHistoryEntry;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRepository;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.ShowMaterializationDependenciesStatement;
import org.pangrova.parser.api.ast.statement.ShowMaterializationGcHistoryStatement;
import org.pangrova.parser.api.ast.statement.ShowMaterializationRefreshHistoryStatement;
import org.pangrova.parser.api.ast.statement.ShowMaterializationsStatement;
import org.pangrova.security.api.authorization.AccessControl;

/**
 * Read-only system surfaces over the durable materialization kernel.
 *
 * <p>Every projection is tenant-scoped and served from metadata only; no
 * physical generation is opened and no object definition is recompiled.</p>
 */
public final class KernelMaterializationObservabilityService {

    private static final int HISTORY_LIMIT = 1000;

    private final MaterializationRepository repository;
    private final AccessControl accessControl;

    /**
     * Creates the observability read model.
     *
     * @param accessControl current object access policy
     * @param repository durable materialization repository
     */
    public KernelMaterializationObservabilityService(MaterializationRepository repository,
            AccessControl accessControl) {
        this.accessControl = Objects.requireNonNull(accessControl, "accessControl");
        this.repository = Objects.requireNonNull(repository, "repository");
    }

    /**
     * Lists materialization objects of the authenticated tenant.
     *
     * @param statement SHOW statement
     * @param context statement execution context
     * @return result rows
     */
    public StatementResult listObjects(ShowMaterializationsStatement statement,
            StatementExecutionContext context) {
        return new MaterializationStatusReader(repository, accessControl).all(context);
    }

    /**
     * Lists refresh attempts of one object or the whole tenant.
     *
     * @param statement SHOW statement
     * @param context statement execution context
     * @return result rows
     */
    public StatementResult listRefreshHistory(
            ShowMaterializationRefreshHistoryStatement statement,
            StatementExecutionContext context) {
        var authorizer = new CoordinatorMaterializationAuthorizer(context.session(), accessControl);
        List<RefreshHistoryEntry> rows = repository.findAttempts(tenant(context),
                        scoped(statement.object(), context, authorizer), HISTORY_LIMIT).stream()
                .filter(attempt -> authorizer.mayRead(attempt.object()))
                .map(RefreshHistoryEntry::from)
                .toList();
        return MaterializationHistoryRows.attempts(rows);
    }

    /**
     * Lists recorded dependency edges.
     *
     * @param statement SHOW statement
     * @param context statement execution context
     * @return result rows
     */
    public StatementResult listDependencies(
            ShowMaterializationDependenciesStatement statement,
            StatementExecutionContext context) {
        var authorizer = new CoordinatorMaterializationAuthorizer(context.session(), accessControl);
        List<Dependency> rows = repository.findDependencies(tenant(context),
                        scoped(statement.object(), context, authorizer)).stream()
                .filter(edge -> authorizer.mayRead(edge.downstream()) && authorizer.mayRead(edge.upstream()))
                .toList();
        return MaterializationHistoryRows.dependencies(rows);
    }

    /**
     * Lists garbage-collection decisions.
     *
     * @param statement SHOW statement
     * @param context statement execution context
     * @return result rows
     */
    public StatementResult listGcHistory(ShowMaterializationGcHistoryStatement statement,
            StatementExecutionContext context) {
        var authorizer = new CoordinatorMaterializationAuthorizer(context.session(), accessControl);
        List<GcHistoryEntry> rows = repository.findGcHistory(tenant(context),
                        scoped(statement.object(), context, authorizer), HISTORY_LIMIT).stream()
                .filter(entry -> authorizer.mayRead(entry.object()))
                .toList();
        return MaterializationHistoryRows.gcHistory(rows);
    }

    private static TenantId tenant(StatementExecutionContext context) {
        return MaterializationKernelFactory.tenant(context);
    }

    private static Optional<MaterializationId> scoped(Optional<Identifier> name,
            StatementExecutionContext context, CoordinatorMaterializationAuthorizer authorizer) {
        return name.map(value -> {
            MaterializationId object = MaterializationNames.object(value, context, "Materialization");
            authorizer.requireRead(object, MaterializationKernelFactory.principal(context));
            return object;
        });
    }

}
