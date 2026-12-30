package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.PaimonCatalogClient;
import org.pangrova.metastore.client.SourceCatalogAclView.ManagedDdl;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.AlterTableStatement;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.api.ast.statement.DescribeTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;
import org.pangrova.server.coordinator.bootstrap.MetaQueryJournalPublisher.InitialQueryEvent;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.table.config.TableControlSettings;

import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/** Authorize a single Paimon statement on the current serving deployment. No SDK data read is admitted here. */
record MetaPaimonTables(CoordinatorMetaCatalogAuthority authority, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, Optional<Path> pluginDirectory) {
    StatementResult execute(Statement statement, StatementExecutionContext context, QualifiedTableName target,
            Function<Selection, StatementResult> action) {
        var session = context.session();
        var state = context.stateMachine();
        if (!PaimonCreateDeclaration.foregroundCreate(session) || !state.hasJournalOwnership()
                || !state.isOwnedBy(session.userIdentity().principal())
                || !session.tenantId().equals(state.getTenantId())
                || !state.hasConnectorAuthority()
                || session.queryAuthority().orElseThrow() != state.connectorAuthority()
                || !TableControlSettings.fromSystemProperties().enabled()) {
            throw new SecurityException("Paimon metadata requires its live foreground statement");
        }
        try (var operation = state.connectorAuthority().enterOperation()) {
            if (state.getSql() == null || !statement.equals(new AntlrSqlParser().parse(state.getSql()))) {
                throw new SecurityException("Paimon metadata differs from the admitted SQL");
            }
            var access = authority.read(session.userIdentity());
            String tenant = session.tenantId();
            if (!tenant.equals(access.tenant()) || !permitted(statement, target, access)) {
                throw new AuthorizationDeniedException("Paimon metadata requires the current scope privilege");
            }
            var catalog = access.catalog(target.catalog()).orElseThrow();
            projection.requireCurrent(tenant, List.of(catalog));
            var descriptor = projection.getCatalogDescriptor(target.catalog()).filter(catalog::matches)
                    .filter(MetaCatalogDeploymentProjection::managedPaimon)
                    .orElseThrow(() -> new IllegalArgumentException("Expected a managed Paimon catalog"));
            return action.apply(new Selection(access, session.userIdentity().principal(), target, descriptor,
                    projection, projection.requirePaimonNamespace(descriptor)));
        } catch (PaimonCatalogClient.Conflict conflict) {
            String operation = statement instanceof CreateTableStatement ? "CREATE" : "ALTER";
            throw new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                    "Paimon " + operation + " rejected: CONFLICT", conflict);
        }
    }

    private static boolean permitted(Statement statement, QualifiedTableName target,
            CoordinatorMetaCatalogAuthority.Access access) {
        var catalog = target.catalog();
        var schema = target.schema();
        if (InternalNamespace.isReservedSchema(schema) || InternalNamespace.isReservedTable(target.table())) {
            return false;
        }
        if (statement instanceof CreateTableStatement) {
            return access.canManage(ManagedDdl.CREATE_TABLE, catalog, schema);
        }
        if (statement instanceof AlterTableStatement.AddColumn) {
            return access.canManage(ManagedDdl.ALTER, catalog, schema);
        }
        return statement instanceof DescribeTableStatement && access.canAccessSchema(catalog, schema)
                && access.canShowColumns(catalog, schema, target.table());
    }

    Map<String, String> resolved(Selection selection) {
        var descriptor = selection.descriptor();
        String tenant = selection.access().tenant();
        var properties = new HashMap<String, String>();
        descriptor.providerProperties().forEach((key, value) ->
                properties.put(key, SecretTemplates.resolve(secrets, value, tenant)));
        CatalogStorageRoutingContract.validateResolved(descriptor.provider(), descriptor.properties(), properties);
        return Map.copyOf(properties);
    }

    record Selection(CoordinatorMetaCatalogAuthority.Access access, String actor, QualifiedTableName target,
            CatalogDescriptor descriptor, MetaCatalogDeploymentProjection projection, ByteString namespace) {
        Instant limit(InitialQueryEvent binding) {
            Instant deadline = earlier(access.deadline(),
                    earlier(binding.admissionExpiry(), binding.owner().anchor().expiresAt()));
            access.workflow().limit(deadline);
            return deadline;
        }

        private static Instant earlier(Instant a, Instant b) {
            return a.isBefore(b) ? a : b;
        }

        PaimonCatalogClient.Schema read(PaimonCatalogClient.SchemaPurpose purpose, Instant deadline) {
            var row = access.runtime().paimonCatalog().read(access.tenant(), actor, target.catalog(),
                    descriptor.incarnationId(), descriptor.revision(), target.schema(), target.table(),
                    purpose, deadline, access.workflow());
            return requireRow(row);
        }

        PaimonCatalogClient.Schema readPrivateIssuer(String originalQueryId, Instant deadline) {
            var row = access.runtime().paimonCatalog().privateIssuer(access.tenant(), actor, target.catalog(),
                    descriptor.incarnationId(), descriptor.revision(), target.schema(), target.table(),
                    originalQueryId, deadline, access.workflow());
            if (row.published().isPresent()) throw new SecurityException("Private first writer was already spent");
            return requireRow(row);
        }

        PaimonCatalogClient.Foreground foreground() {
            var cut = access.runtime().paimonCatalog().foreground(access.tenant(), actor, target.catalog(),
                    descriptor.incarnationId(), descriptor.revision(), target.schema(), target.table(),
                    access.deadline(), access.workflow());
            requireRow(cut.schema());
            return cut;
        }

        PaimonCatalogClient.Schema requireRow(PaimonCatalogClient.Schema row) {
            if (!row.tenant().equals(access.tenant()) || !row.actor().equals(actor)
                    || !row.catalog().equals(target.catalog()) || !row.schema().equals(target.schema())
                    || !row.table().equals(target.table()) || !row.incarnation().equals(descriptor.incarnationId())
                    || row.catalogRevision() != descriptor.revision() || !row.nativeNamespace().equals(namespace)
                    || row.authorizationRevision() != access.revision()) {
                throw new SecurityException("Paimon schema does not match the authorized table");
            }
            requireCurrent();
            return row;
        }

        void requireCurrent() {
            access.requireLive();
            access.workflow().requireLive();
            var current = descriptor.deploymentUse() == org.pangrova.metadata.api.enums.CatalogDeploymentUse.PRIVATE_RETAINED_METADATA
                    ? projection.requirePrivatePaimonNamespace(access.tenant(), descriptor) : projection.requirePaimonNamespace(descriptor);
            if (!namespace.equals(current)) {
                throw new SecurityException("Paimon catalog changed during statement");
            }
        }

        void requireOriginal(StatementExecutionContext context, InitialQueryEvent binding) {
            requireCurrent();
            if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) {
                throw new SecurityException("Paimon admission changed");
            }
        }
    }
}
