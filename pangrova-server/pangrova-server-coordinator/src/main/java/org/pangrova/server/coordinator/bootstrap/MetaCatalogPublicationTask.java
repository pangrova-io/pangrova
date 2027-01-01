package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.statement.dml.DmlExpressionEvaluator;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogIntentCodec;
import org.pangrova.parser.api.ast.statement.DropCatalogStatement;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.parser.api.ast.CreateCatalogStatement;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.AlterCatalogStatement;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogConfigPublication;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

/** Publishes a tenant catalog descriptor under the original admitted execution. */
record MetaCatalogPublicationTask(CoordinatorMetaCatalogAuthority authority, MetaCatalogDeploymentProjection projection,
        java.util.Optional<org.pangrova.metadata.catalog.registry.CatalogRegistry> installedConnectors)
        implements MetadataTask<Statement> {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @Override
    public StatementResult execute(Statement statement, StatementExecutionContext context) {
        CoordinatorMetaSqlSessionAdmission.requireOriginal(statement, context);
        var session = context.session();
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        var selection = session.sqlSessionAdmission().orElseThrow();
        CoordinatorMetaCatalogAuthority.Access access;
        if (statement instanceof CreateCatalogStatement create) {
            access = authority.requireCreate(session.userIdentity(), create.name());
        } else if (statement instanceof AlterCatalogStatement alter) {
            access = authority.requireAlter(session.userIdentity(), alter.name());
        } else if (statement instanceof DropCatalogStatement drop) {
            access = authority.requireDrop(session.userIdentity(), drop.name());
        } else {
            throw new IllegalArgumentException("Expected catalog DDL");
        }
        if (!session.tenantId().equals(access.tenant()) || !binding.subject().principal().equals(access.principal())) {
            throw new SecurityException("Catalog subject changed");
        }
        var runtime = access.runtime();
        var end = MetaCallDeadline.absoluteAfter(TIMEOUT);
        if (access.deadline().isBefore(end)) end = access.deadline();
        var deadline = earliest(end, binding.admissionExpiry(), binding.owner().anchor().expiresAt());
        var workflow = access.workflow();
        workflow.limit(deadline);
        if (statement instanceof DropCatalogStatement drop) {
            var snapshot = access.catalog(drop.name()).orElseThrow();
            projection.requireCurrent(access.tenant(), List.of(snapshot));
            var original = new SourceCatalogIntentCodec.DropIntent(context.queryId(), access.tenant(),
                    access.principal(), binding.owner(), snapshot.descriptorSha256(), snapshot.name(),
                    snapshot.incarnationId(), snapshot.revision());
            var subject = CoordinatorMetaSqlSessionAdmission.attestCatalog(selection, runtime.sourceIssuerAuthority(),
                    original, deadline, workflow);
            access.requireLive();
            if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) {
                throw new SecurityException("Catalog execution changed");
            }
            var result = runtime.sourceCatalogAuthority().drop(original, subject, deadline, workflow);
            if (!(result instanceof SourceCatalogAuthorityClient.Committed)) {
                throw new CatalogBackendException("Catalog removal was not confirmed");
            }
            runtime.refreshPublishedCatalog(true);
            return new StatementResult(List.of(), List.of(), null, StatementCategory.DDL);
        }
        var request = new CatalogConfigPublication.Request(session.tenantId(), binding.subject().principal(),
                binding.owner(), deadline, workflow, draft -> {
                    access.requireLive();
                    CoordinatorMetaSqlSessionAdmission.requireDdl(context);
                    return CoordinatorMetaSqlSessionAdmission.attestCatalog(selection, runtime.sourceIssuerAuthority(),
                            draft, deadline, workflow);
                });
        try {
            if (statement instanceof CreateCatalogStatement create) {
                var properties = new java.util.TreeMap<>(DmlExpressionEvaluator.convertProperties(create.properties()));
                String configured = properties.remove("connector");
                String provider = create.connectorType().orElse(configured);
                if (provider == null || provider.isBlank() || configured != null && !provider.equals(configured)
                        || properties.keySet().stream().anyMatch(MetaCatalogPublicationTask::reserved)) {
                    throw new IllegalArgumentException("Expected one provider and tenant-local properties");
                }
                String incarnation = org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                        "PANGROVA-CATALOG-INCARNATION-V17\0" + binding.owner().anchor().executionId());
                var descriptor = new CatalogDescriptor(create.name(), CatalogType.CONNECTOR, provider,
                        CatalogState.ACTIVE, properties, "", java.util.Set.of(access.tenant()), incarnation, 1);
                var installed = installedConnectors.orElseThrow(() ->
                        new CatalogBackendException("Catalog publication requires the installed connector inventory"));
                installed.requireDeploymentOwner(projection);
                var sealed = installed.sealInstalledConnectorForPublication(descriptor);
                runtime.catalogWriter().create(sealed, request, runtime.sourceCatalogAuthority(),
                        runtime.catalogConfigProviderAuthority());
            } else {
                var alter = (AlterCatalogStatement) statement;
                var snapshot = access.catalog(alter.name()).orElseThrow();
                projection.requireCurrent(session.tenantId(), List.of(snapshot));
                var changes = DmlExpressionEvaluator.convertProperties(alter.properties());
                var expected = changes.remove("pangrova.expected-deployment");
                if (expected != null && !expected.equals(snapshot.incarnationId() + "/" + snapshot.revision())) {
                    throw new CatalogBackendException("Catalog deployment changed before alteration");
                }
                alter.properties().forEach((key, value) -> {
                    if (value.isNull()) changes.put(key, null);
                });
                if (changes.keySet().stream().anyMatch(MetaCatalogPublicationTask::reserved)) {
                    throw new IllegalArgumentException("Catalog identity and tenant policy are immutable");
                }
                runtime.catalogWriter().alter(projection, alter.name(), snapshot.descriptorSha256(),
                        changes, request, runtime.sourceCatalogAuthority(), runtime.catalogConfigProviderAuthority());
            }
            runtime.refreshPublishedCatalog(false);
        } catch (IOException failure) {
            throw new CatalogBackendException("Catalog configuration publication was not confirmed", failure);
        }
        return new StatementResult(List.of(), List.of(), null, StatementCategory.DDL);
    }

    private static boolean reserved(String key) {
        return "connector".equalsIgnoreCase(key) || "allowed-tenants".equalsIgnoreCase(key)
                || "allow-all-tenants".equalsIgnoreCase(key);
    }

    private static Instant earliest(Instant end, Instant admission, Instant owner) {
        var bound = end.isBefore(admission) ? end : admission;
        return bound.isBefore(owner) ? bound : owner;
    }
}
