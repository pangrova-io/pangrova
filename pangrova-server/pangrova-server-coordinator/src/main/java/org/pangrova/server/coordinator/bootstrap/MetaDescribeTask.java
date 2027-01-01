package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient;
import org.pangrova.metastore.client.PaimonCatalogClient.SchemaPurpose;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.parser.api.ast.statement.DescribeTableStatement;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.DescribeRelation;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Resolve ordinary DESCRIBE through the currently selected format, without granting a data scan. */
record MetaDescribeTask(CoordinatorMetaCatalogAuthority authority, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, Optional<Path> plugins) implements MetadataTask<DescribeTableStatement> {
    @Override
    public StatementResult execute(DescribeTableStatement statement, StatementExecutionContext context) {
        var session = context.session();
        var relation = DescribeRelation.resolve(statement, session);
        if (statement.extended() || relation.relation().metadataKind().isPresent()) {
            throw new IllegalArgumentException("Expected an ordinary table description");
        }
        var target = relation.base();
        MetaTableLifecycle.requireForeground(context, target);
        var state = context.stateMachine();
        try (var operation = state.connectorAuthority().enterOperation()) {
            CoordinatorMetaSqlSessionAdmission.requireOriginal(statement, context);
            var access = authority.read(session.userIdentity());
            if (!access.tenant().equals(session.tenantId())
                    || !access.principal().equals(session.userIdentity().principal())
                    || !access.canAccessSchema(target.catalog(), target.schema())
                    || !access.canShowColumns(target.catalog(), target.schema(), target.table())) throw denied();
            var catalog = access.catalog(target.catalog()).orElseThrow(MetaDescribeTask::denied);
            projection.requireCurrent(access.tenant(), List.of(catalog));
            var descriptor = projection.getCatalogDescriptor(target.catalog()).filter(catalog::matches)
                    .filter(MetaCatalogDeploymentProjection::supportsNameListing)
                    .filter(d -> !d.properties().containsKey("external_read_root"))
                    .orElseThrow(MetaDescribeTask::denied);
            var binding = admitted(context, access);
            access.workflow().limit(binding.owner().anchor().expiresAt());
            var name = new SchemaTableName(target.schema(), target.table());
            var metadata = switch (descriptor.provider()) {
                case "paimon" -> paimon(access, target, descriptor);
                case "iceberg" -> iceberg(access, target, catalog, binding);
                case "lance" -> lance(access, name, catalog);
                default -> throw denied();
            };
            if (!name.equals(metadata.table()) || metadata.typedColumns().isEmpty()) throw denied();
            var rows = ShowDescribeExecutor.describeRows(metadata);
            if (!binding.equals(admitted(context, access))) throw denied();
            projection.requireCurrent(access.tenant(), List.of(catalog));
            access.requireLive();
            access.workflow().requireLive();
            return StatementResult.fromRows(rows, null, StatementCategory.SHOW);
        }
    }

    private record Admission(DdlOwner owner, String acceptanceSha256) {}

    /** Authenticated foreground reads can have a durable acceptance without an explicit SQL session. */
    private static Admission admitted(StatementExecutionContext context, Access access) {
        var state = context.stateMachine();
        var session = context.session();
        if (!context.queryId().equals(session.queryId()) || state.isTerminal() || !state.hasJournalOwnership()
                || !state.hasJournalPublisher() || state.connectorAuthority().isClosed()
                || state.connectorAuthority() != session.queryAuthority().orElseThrow()
                || !context.queryId().equals(state.connectorAuthority().queryId())
                || !state.isOwnedBy(access.principal()) || !access.tenant().equals(state.getTenantId())) throw denied();
        var queued = state.journalEvent(QueryState.QUEUED, () -> { throw denied(); });
        var acceptance = state.journalAcceptanceSha256(queued);
        var owner = MetaQueryOwner.from(access.runtime()).requireOwner(state.journalGrant(),
                context.queryId(), access.deadline());
        if (session.sqlSessionAdmission().isPresent()) {
            var original = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
            if (!owner.equals(original.owner()) || !acceptance.equals(original.acceptanceSha256())) throw denied();
            access.workflow().limit(original.admissionExpiry());
        }
        return new Admission(owner, acceptance);
    }

    private ConnectorTableMetadata paimon(Access access, QualifiedTableName target, CatalogDescriptor descriptor) {
        var tables = new MetaPaimonTables(authority, projection, secrets, plugins);
        var selected = new MetaPaimonTables.Selection(access, access.principal(), target, descriptor, projection,
                projection.requirePaimonNamespace(descriptor));
        var row = selected.read(SchemaPurpose.DESCRIBE, access.deadline());
        var metadata = MetaPaimonRead.describeSchema(tables, selected, row);
        selected.requireCurrent();
        return metadata;
    }

    private ConnectorTableMetadata lance(Access access, SchemaTableName name, CatalogSnapshot catalog) {
        var runtime = access.runtime();
        var target = new LanceDeclarationClient.Name(access.tenant(), access.principal(), access.revision(),
                catalog.name(), catalog.incarnationId(), catalog.revision(), name.schema(), name.table());
        var deadline = access.deadline();
        var bytes = runtime.sourcePublicationAuthority().lanceNamespaces()
                .describe(runtime.sourceActor(deadline), target, deadline, access.workflow());
        return MetaLanceCreation.installed(plugins, format -> format.describe(name, bytes.toByteArray()));
    }

    private ConnectorTableMetadata iceberg(Access access, QualifiedTableName name,
            CatalogSnapshot catalog, Admission binding) {
        var client = access.runtime().managedIcebergCatalogAuthority();
        var head = table(access, name, catalog);
        var target = new IcebergInputReader.Target(access.tenant(), access.principal(), access.revision(),
                catalog.name(), catalog.incarnationId(), catalog.revision(), name.schema(), name.table());
        var uuid = Optional.of(UUID.fromString(head.tableUuid()));
        var reader = client.inputs();
        var result = reader.read(target, uuid, Optional.empty(), Optional.empty(), access.deadline(), access.workflow());
        // A revision-one import can already have a positive snapshot. An authenticated CREATE
        // without a snapshot must instead prove its original immutable declaration.
        if (result instanceof IcebergInputReader.Unavailable unavailable
                && unavailable.reason() == org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.PERMISSION_DENIED
                && head.headRevision() == 1 && head.previousMetadataLocation() == null) {
            result = reader.readEmptyDeclaration(target, uuid, Optional.empty(), binding.owner(),
                    binding.acceptanceSha256(), access.deadline(), access.workflow());
        }
        if (!(result instanceof IcebergInputReader.Input input) || !head.equals(input.table())
                || input.columns().stream().anyMatch(column -> !column.readable())) throw denied();
        var metadata = new MetaIcebergPlanningRead(projection, secrets).declaration(name, catalog, access, input)
                .selection().declaration().requireExactDeclaration();
        if (!head.equals(table(access, name, catalog))) throw denied();
        return metadata;
    }

    private static ManagedIcebergCatalogAuthorityClient.Table table(Access access, QualifiedTableName name,
            CatalogSnapshot catalog) {
        var result = access.runtime().managedIcebergCatalogAuthority().read(access.tenant(), access.principal(),
                catalog.name(), catalog.incarnationId(), catalog.revision(),
                new ManagedIcebergCatalogAuthorityClient.LoadTable(name.schema(), name.table()),
                access.deadline(), access.workflow());
        if (!(result instanceof ManagedIcebergCatalogAuthorityClient.Observation o)
                || !o.value().present() || o.value().tables().size() != 1) throw denied();
        return o.value().tables().get(0);
    }

    private static AuthorizationDeniedException denied() {
        return new AuthorizationDeniedException("No authorized current managed table description");
    }
}
