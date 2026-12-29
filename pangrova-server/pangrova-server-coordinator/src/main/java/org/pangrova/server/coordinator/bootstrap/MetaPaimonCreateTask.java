package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.PaimonCatalogClient;
import org.pangrova.metastore.client.SourceCatalogAclView.ManagedDdl;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.table.config.TableControlSettings;

import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Registers the initial native Paimon schema under the original, admitted SQL execution. */
record MetaPaimonCreateTask(CoordinatorMetaCatalogAuthority authority, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, Optional<Path> pluginDirectory) implements MetadataTask<CreateTableStatement> {
    @Override
    public StatementResult execute(CreateTableStatement statement, StatementExecutionContext context) {
        var session = context.session();
        var state = context.stateMachine();
        if (!PaimonCreateDeclaration.foregroundCreate(session) || !state.hasJournalOwnership()
                || !state.isOwnedBy(session.userIdentity().principal())
                || !session.tenantId().equals(state.getTenantId())
                || !state.hasConnectorAuthority()
                || session.queryAuthority().orElseThrow() != state.connectorAuthority()
                || !TableControlSettings.fromSystemProperties().enabled()) {
            throw new SecurityException("Paimon CREATE requires its live foreground statement");
        }
        try (var operation = state.connectorAuthority().enterOperation()) {
            if (state.getSql() == null || !statement.equals(new AntlrSqlParser().parse(state.getSql()))) {
                throw new SecurityException("Paimon CREATE differs from the admitted SQL");
            }
            return publish(statement, context);
        }
    }

    private StatementResult publish(CreateTableStatement statement, StatementExecutionContext context) {
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        var session = context.session();
        var target = StatementTableTargets.resolve(statement, session);
        var access = authority.read(session.userIdentity());
        var tenant = session.tenantId();
        if (!tenant.equals(access.tenant())
                || !access.canManage(ManagedDdl.CREATE_TABLE, target.catalog(), target.schema())) {
            throw new AuthorizationDeniedException("Paimon CREATE_TABLE requires the current schema grant");
        }
        var catalog = access.catalog(target.catalog()).orElseThrow();
        projection.requireCurrent(tenant, List.of(catalog));
        var descriptor = projection.getCatalogDescriptor(target.catalog()).filter(catalog::matches)
                .filter(MetaCatalogDeploymentProjection::managedPaimon)
                .orElseThrow(() -> new IllegalArgumentException("Expected a managed Paimon catalog"));
        var namespace = projection.requirePaimonNamespace(descriptor);
        var deadline = earlier(access.deadline(),
                earlier(binding.admissionExpiry(), binding.owner().anchor().expiresAt()));
        var workflow = access.workflow();
        workflow.limit(deadline);
        var uuid = PaimonCreateDeclaration.tableId(tenant, catalog.name(), catalog.incarnationId(),
                context.queryId(), binding.acceptanceSha256());
        var declaration = PaimonCreateDeclaration.build(statement, uuid, resolved(descriptor, tenant), pluginDirectory);
        var intent = new PaimonCatalogClient.Intent(binding.owner(), binding.acceptanceSha256(),
                tenant, binding.subject().principal(), access.revision(), catalog.name(), catalog.incarnationId(),
                catalog.revision(), target.schema(), target.table(), declaration.uuid(), declaration.root(),
                declaration.storageNamespace(), namespace,
                declaration.schema().fingerprint(), declaration.schema().wire());
        var runtime = access.runtime();
        CoordinatorMetaSqlSessionAdmission.attestPaimon(session.sqlSessionAdmission().orElseThrow(),
                runtime.sourceIssuerAuthority(), intent, deadline, workflow);
        access.requireLive();
        if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))
                || !namespace.equals(projection.requirePaimonNamespace(descriptor))) {
            throw new SecurityException("Paimon CREATE admission or catalog changed");
        }
        try {
            runtime.paimonCatalog().create(intent, deadline, workflow);
        } catch (PaimonCatalogClient.Conflict conflict) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                    "Paimon CREATE rejected: CONFLICT", conflict);
        }
        return StatementResult.fromRows(List.of(), target.toString(), StatementCategory.DDL);
    }

    private Map<String, String> resolved(CatalogDescriptor descriptor, String tenant) {
        var properties = new HashMap<String, String>();
        descriptor.providerProperties().forEach((key, value) ->
                properties.put(key, SecretTemplates.resolve(secrets, value, tenant)));
        CatalogStorageRoutingContract.validateResolved(descriptor.provider(), descriptor.properties(), properties);
        return Map.copyOf(properties);
    }

    private static Instant earlier(Instant a, Instant b) {
        return a.isBefore(b) ? a : b;
    }
}
