package org.pangrova.coordinator.materialization;

import java.util.Objects;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.execution.dispatch.task.CtasTask;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.port.Clock;
import org.pangrova.materialization.extension.MaterializationExtensionRegistry;
import org.pangrova.materialization.api.port.PublicationVerifier;
import org.pangrova.materialization.usecase.KernelPorts;
import org.pangrova.materialization.usecase.MaterializationService;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.materialization.api.publication.MaterializationCatalog;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRepository;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationPlanAdmissionStore;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadHoldStore;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadReleaseStore;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.security.api.authorization.AccessControl;

/**
 * Builds kernel collaborators bound to one coordinator statement.
 *
 * <p>The planner, executor, fence, and authorizer all observe the exact query
 * identity, session, tenant, and execution anchor of the current statement.
 * There is no ambient or cached command identity.</p>
 */
public final class MaterializationKernelFactory {

    private final MaterializationExtensionRegistry extensions;
    private final RetainedAuthorityStores retainedAuthority;
    private final MaterializationRepository repository;
    private final MaterializationCatalog catalog;
    private final CatalogRegistry catalogs;
    private final HighAvailabilityCoordinationService coordination;
    private final CtasTask ctas;
    private final NativeMaterializationCommits commits;
    private final AccessControl accessControl;
    private final java.util.function.Supplier<SqlCompiler> compiler;

    /**
     * Creates the kernel factory.
     *
     * @param repository durable materialization repository
     * @param catalog published-materialization read model
     * @param catalogs connector catalog registry
     * @param coordination leader election
     * @param ctas native CTAS task
     * @param commits original Native publication captures
     * @param accessControl current authorization policy
     */
    public MaterializationKernelFactory(MaterializationRepository repository,
            MaterializationCatalog catalog, CatalogRegistry catalogs,
            HighAvailabilityCoordinationService coordination, CtasTask ctas,
            NativeMaterializationCommits commits, AccessControl accessControl,
            java.util.function.Supplier<SqlCompiler> compiler, MaterializationExtensionRegistry extensions,
            RetainedAuthorityStores retainedAuthority) {
        this.extensions = Objects.requireNonNull(extensions, "extensions");
        this.retainedAuthority = Objects.requireNonNull(retainedAuthority, "retainedAuthority");
        this.repository = Objects.requireNonNull(repository, "repository");
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.catalogs = Objects.requireNonNull(catalogs, "catalogs");
        this.coordination = Objects.requireNonNull(coordination, "coordination");
        this.ctas = Objects.requireNonNull(ctas, "ctas");
        this.commits = Objects.requireNonNull(commits, "commits");
        this.accessControl = Objects.requireNonNull(accessControl, "accessControl");
        this.compiler = Objects.requireNonNull(compiler, "compiler");
    }

    /** Existing durable admissions and exact original retained reads. */
    public record RetainedAuthorityStores(MaterializationPlanAdmissionStore admissions,
            MaterializationRetainedReadHoldStore holds, MaterializationRetainedReadReleaseStore releases) {
        public RetainedAuthorityStores {
            Objects.requireNonNull(admissions, "admissions");
            Objects.requireNonNull(holds, "holds");
            Objects.requireNonNull(releases, "releases");
        }
    }

    /**
     * Builds a kernel service bound to one statement execution.
     *
     * @param context statement execution context
     * @return materialization service
     */
    public MaterializationService service(StatementExecutionContext context) {
        TenantId tenant = tenant(context);
        CoordinatorExecutionFence fence = new CoordinatorExecutionFence(
                coordination, context.queryId(), coordination::getActiveLeaderEpoch);
        CoordinatorMaterializationPlanner planner = new CoordinatorMaterializationPlanner(
                compiler.get(), context.session(), catalogs, catalog, tenant, accessControl);
        return new MaterializationService(new KernelPorts(
                repository,
                catalog,
                planner,
                new NativeCtasExecutionEngine(context, catalogs, ctas, commits, compiler,
                        new MaterializationRetainedAdmission.RuntimeAuthority(
                                retainedAuthority.admissions(), retainedAuthority.holds(), commits,
                                repository::findGeneration,
                                coordination::requireExecutionAnchor, coordination::validateDurableExecutionToken,
                                extensions, this::compilerForRead, accessControl)),
                sourcePinning(java.util.Optional.of(context)),
                new CoordinatorMaterializationAuthorizer(context.session(), accessControl),
                fence,
                fence,
                verifier(),
                extensions,
                new UuidIdGenerator(),
                new CoordinatorClock()));
    }

    CoordinatorRetainedReadRelease retainedReadRelease() {
        return new CoordinatorRetainedReadRelease(catalogs, retainedAuthority.releases());
    }

    public MaterializationRepository repository() {
        return repository;
    }

    public MaterializationCatalog catalog() {
        return catalog;
    }

    public CatalogRegistry catalogs() {
        return catalogs;
    }

    public NativeMaterializationCommits commits() {
        return commits;
    }

    public CoordinatorExecutionFence fence(String queryId) {
        return new CoordinatorExecutionFence(
                coordination, queryId, coordination::getActiveLeaderEpoch);
    }

    public PublicationVerifier verifier() {
        return new NativeCommitPublicationVerifier(commits, new CoordinatorGenerationOutputRetention(catalogs));
    }

    /** Returns the shared ordinary and original retained FULL pinning strategy. */
    public org.pangrova.materialization.api.port.SourceSnapshotPinner sourcePinning() {
        return sourcePinning(java.util.Optional.empty());
    }

    private org.pangrova.materialization.api.port.SourceSnapshotPinner sourcePinning(
            java.util.Optional<StatementExecutionContext> context) {
        var authority = new CoordinatorSourceSnapshotPinner.OriginalRetentionAuthority(
                new CoordinatorRetainedReadHolds(catalogs, retainedAuthority.holds()),
                coordination::requireExecutionAnchor);
        return new CoordinatorSourceSnapshotPinner(catalogs, java.util.Optional.of(authority),
                context.map(statement -> (attempt, base) -> {
                    var actor = statement.session();
                    var definition = repository.findDefinition(attempt.object(), attempt.definitionRevision())
                            .orElseThrow();
                    if (!actor.queryId().equals(attempt.fence().executionAnchor()) || actor.userIdentity() == null
                            || !actor.tenantId().equals(attempt.object().tenant().value())
                            || !actor.userIdentity().principal().equals(attempt.definer().name())
                            || !actor.userIdentity().groups().equals(definition.definerGroups())) {
                        throw MaterializationException.fenceRejected("Retained interval requires its original definer");
                    }
                    return PublishedMaterializationBaseRead.observe(base, actor, catalogs, commits,
                            this::compilerForRead, accessControl);
                }));
    }

    private SqlCompiler compilerForRead(QuerySession selected) {
        return compiler.get().forSession(SessionContextConverter.toConnectorSession(selected),
                selected.publicationRevision());
    }

    public Clock clock() {
        return new CoordinatorClock();
    }

    MaterializationStatusReader statusReader() {
        return new MaterializationStatusReader(repository, accessControl);
    }

    org.pangrova.query.dispatch.StatementResult describeStatus(StatementExecutionContext context,
            org.pangrova.materialization.api.enums.MaterializationKind kind,
            org.pangrova.materialization.api.domain.MaterializationId object) {
        return statusReader().describe(context, kind, object, () -> new CoordinatorMaterializationPlanner(
                compiler.get(), context.session(), catalogs, catalog, tenant(context), accessControl));
    }

    /**
     * Returns the authenticated tenant, falling back to {@code default}.
     *
     * @param context statement execution context
     * @return tenant identity
     */
    public static TenantId tenant(StatementExecutionContext context) {
        String tenant = context.session().tenantId();
        return new TenantId(tenant == null || tenant.isBlank() ? "default" : tenant);
    }

    /**
     * Returns the authenticated principal or rejects the command.
     *
     * @param context statement execution context
     * @return principal identity
     */
    public static Principal principal(StatementExecutionContext context) {
        if (context.session().userIdentity() == null) {
            throw MaterializationException.requestRejected(
                    "materialization commands require an authenticated principal");
        }
        return new Principal(context.session().userIdentity().principal());
    }
}
