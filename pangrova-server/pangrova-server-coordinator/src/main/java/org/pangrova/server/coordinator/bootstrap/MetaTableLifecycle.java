package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec;
import org.pangrova.metastore.client.SourceCatalogAclView.ManagedDdl;
import org.pangrova.metastore.client.TableRenameTarget;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.AlterTableStatement;
import org.pangrova.parser.api.ast.statement.CreateSchemaStatement;
import org.pangrova.parser.api.ast.statement.DropTableStatement;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.table.config.TableControlSettings;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Guard the original foreground DDL and change a binding without releasing its physical root. */
record MetaTableLifecycle(CoordinatorMetaCatalogAuthority authority, MetaCatalogDeploymentProjection projection)
        implements MetadataTask<Statement> {
    static void requireForeground(StatementExecutionContext context, QualifiedTableName table) {
        requireForeground(context, reserved(table));
    }

    static void requireForeground(StatementExecutionContext context, boolean reserved) {
        var state = context.stateMachine();
        var session = context.session();
        if (!TableControlSettings.fromSystemProperties().enabled() || reserved
                || session.internalMaterializationExecution() || session.stageImportWrite().isPresent()
                || session.snapshotReadFence().isPresent() || !session.sourceSnapshots().isEmpty()
                || !session.sourceIncrementalRanges().isEmpty()
                || !state.hasJournalOwnership() || !state.hasConnectorAuthority() || session.userIdentity() == null
                || !state.isOwnedBy(session.userIdentity().principal())
                || !session.tenantId().equals(state.getTenantId())
                || session.queryAuthority().orElseThrow() != state.connectorAuthority()) {
            throw new SecurityException("Managed DDL requires the original foreground owner");
        }
    }

    static QualifiedTableName renameTarget(QualifiedTableName source, List<String> parts) {
        var target = org.pangrova.metadata.resolution.QualifiedTableNames.resolveRenameTarget(parts, source);
        if (!source.catalog().equals(target.catalog()) || reserved(target)) {
            throw new AuthorizationDeniedException("Invalid managed table destination");
        }
        if (target.equals(source)) throw new IllegalArgumentException("Unchanged managed table destination");
        return target;
    }

    private static boolean reserved(QualifiedTableName name) {
        return InternalNamespace.isReservedSchema(name.schema()) || InternalNamespace.isReservedTable(name.table());
    }

    @Override
    public StatementResult execute(Statement statement, StatementExecutionContext context) {
        if (statement instanceof CreateSchemaStatement create) return createSchema(create, context);
        var source = StatementTableTargets.resolve(statement, context.session());
        requireForeground(context, source);
        try (var ignored = context.stateMachine().connectorAuthority().enterOperation()) {
            CoordinatorMetaSqlSessionAdmission.requireOriginal(statement, context);
            QualifiedTableName destination = null;
            if (statement instanceof AlterTableStatement.RenameTable rename) {
                destination = renameTarget(source, rename.newName().parts());
            } else if (!(statement instanceof DropTableStatement)) {
                throw new IllegalArgumentException("Expected RENAME TABLE or DROP TABLE");
            }
            apply(context, source, destination, statement instanceof DropTableStatement drop && drop.ifExists());
            return StatementResult.fromRows(List.of(), source.toString(), StatementCategory.DDL);
        }
    }

    private StatementResult createSchema(CreateSchemaStatement statement, StatementExecutionContext context) {
        var parts = statement.schemaName().parts();
        if (parts.isEmpty() || parts.size() > 2) throw new IllegalArgumentException("Invalid schema name");
        var catalog = parts.size() == 2 ? parts.get(0) : SessionTableNames.defaultCatalog(context.session());
        var schema = parts.get(parts.size() - 1);
        MetaTableLifecycle.requireForeground(context, InternalNamespace.isReservedSchema(schema));
        try (var ignored = context.stateMachine().connectorAuthority().enterOperation()) {
            CoordinatorMetaSqlSessionAdmission.requireOriginal(statement, context);
            var access = authority.read(context.session().userIdentity());
            var descriptor = projection.getCatalogDescriptor(catalog).orElseThrow();
            if (MetaCatalogDeploymentProjection.managedIceberg(descriptor)) {
                createIcebergSchema(context, access, catalog, schema, statement.ifNotExists());
            } else {
                new MetaLanceNamespace(projection).create(context, access, catalog, schema, statement.ifNotExists());
            }
            return StatementResult.fromRows(List.of(), null, StatementCategory.DDL);
        }
    }

    private void createIcebergSchema(StatementExecutionContext context, CoordinatorMetaCatalogAuthority.Access access,
            String name, String schema, boolean conditional) {
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        if (!binding.subject().tenant().equals(access.tenant())
                || !binding.subject().principal().equals(access.principal())
                || !access.canManage(ManagedDdl.CREATE_SCHEMA, name, schema)) {
            throw new AuthorizationDeniedException("Missing schema creation grant");
        }
        var catalog = access.catalog(name).orElseThrow();
        projection.requireCurrent(access.tenant(), List.of(catalog));
        var descriptor = projection.getCatalogDescriptor(name).orElseThrow();
        if (!catalog.matches(descriptor) || !MetaCatalogDeploymentProjection.managedIceberg(descriptor)) {
            throw new SecurityException("Schema deployment changed");
        }
        var deadline = deadline(binding, access);
        if (conditional) {
            var observed = access.runtime().managedIcebergCatalogAuthority().read(access.tenant(), access.principal(),
                    name, catalog.incarnationId(), catalog.revision(),
                    new ManagedIcebergCatalogAuthorityClient.NamespaceName(schema), deadline, access.workflow());
            if (!(observed instanceof ManagedIcebergCatalogAuthorityClient.Observation current)) {
                throw new CatalogBackendException("Cannot establish the current Iceberg namespace");
            }
            access.requireLive();
            if (current.value().present()) return;
            if (current.expiresAt().isBefore(deadline)) deadline = current.expiresAt();
        }
        var permit = new ManagedIcebergCatalogIntentCodec.DdlPermit(binding.owner(),
                binding.acceptanceSha256(), access.revision(), Optional.empty());
        publish(context, access, catalog, deadline, new ManagedIcebergCatalogIntentCodec.CreateNamespace(
                schema, java.util.Map.of(), Optional.of(permit)));
    }

    private void apply(StatementExecutionContext context, QualifiedTableName source,
            QualifiedTableName destination, boolean ifExists) {
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        var session = context.session();
        var access = authority.read(session.userIdentity());
        String name = source.catalog();
        var privilege = destination == null ? ManagedDdl.DROP : ManagedDdl.RENAME_TABLE;
        if (!session.tenantId().equals(access.tenant()) || !binding.subject().tenant().equals(access.tenant())
                || !binding.subject().principal().equals(access.principal())
                || !access.canManage(privilege, name, source.schema())
                || destination != null && (!access.canManage(privilege, name, destination.schema())
                || !access.canManage(ManagedDdl.CREATE_TABLE, name, destination.schema()))) {
            throw new AuthorizationDeniedException("Missing managed table DDL grant");
        }
        var catalog = access.catalog(name).orElseThrow();
        projection.requireCurrent(access.tenant(), List.of(catalog));
        var descriptor = projection.getCatalogDescriptor(name).orElseThrow();
        var rename = Optional.ofNullable(destination).map(to -> new TableRenameTarget(to.schema(), to.table()));
        if (catalog.matches(descriptor) && MetaCatalogDeploymentProjection.managedPaimon(descriptor)) {
            projection.requirePaimonNamespace(descriptor);
            var client = access.runtime().paimonCatalog();
            var selected = client.selectTableChange(binding.owner(), binding.acceptanceSha256(), access.tenant(),
                    access.principal(), name, catalog.incarnationId(), catalog.revision(), source.schema(),
                    source.table(), access.revision(), rename, deadline(binding, access), access.workflow());
            access.requireLive();
            if (selected.isEmpty()) {
                if (ifExists) return;
                throw new CatalogBackendException("Managed Paimon table does not exist");
            }
            var intent = selected.orElseThrow();
            CoordinatorMetaSqlSessionAdmission.attestPaimon(session.sqlSessionAdmission().orElseThrow(),
                    access.runtime().sourceIssuerAuthority(), intent, access.workflow());
            if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) {
                throw new SecurityException("Paimon table DDL admission changed");
            }
            projection.requireCurrent(access.tenant(), List.of(catalog));
            access.requireLive();
            client.applyTableChange(intent, access.workflow());
            return;
        }
        if ("lance".equals(descriptor.provider()) && catalog.matches(descriptor)
                && MetaCatalogDeploymentProjection.supportsNameListing(descriptor)) {
            new MetaLanceNamespace(projection).changeTable(context, access, source, rename, ifExists);
            return;
        }
        if (!catalog.matches(descriptor) || !MetaCatalogDeploymentProjection.managedIceberg(descriptor)) {
            throw new AuthorizationDeniedException("Expected the selected managed Iceberg catalog");
        }
        var deadline = deadline(binding, access);
        var workflow = access.workflow();
        var runtime = access.runtime();
        var client = runtime.managedIcebergCatalogAuthority();
        var result = client.read(access.tenant(), access.principal(), name, catalog.incarnationId(),
                catalog.revision(), new ManagedIcebergCatalogAuthorityClient.LoadTable(source.schema(), source.table()),
                deadline, workflow);
        if (!(result instanceof ManagedIcebergCatalogAuthorityClient.Observation observation)) {
            throw new CatalogBackendException("Cannot establish the original Iceberg head");
        }
        access.requireLive();
        if (!observation.value().present()) {
            if (ifExists) return;
            throw new CatalogBackendException("Managed table does not exist");
        }
        if (observation.expiresAt().isBefore(deadline)) deadline = observation.expiresAt();
        workflow.limit(deadline);
        var table = observation.value().tables().get(0);
        var uuid = UUID.fromString(table.tableUuid());
        var proof = Optional.of(new ManagedIcebergCatalogIntentCodec.DdlPermit(binding.owner(),
                binding.acceptanceSha256(), access.revision(), Optional.empty()));
        ManagedIcebergCatalogIntentCodec.Action action = destination == null
                ? new ManagedIcebergCatalogIntentCodec.DropTable(source.schema(), source.table(), uuid,
                        table.headRevision(), table.metadataLocation(), proof)
                : new ManagedIcebergCatalogIntentCodec.RenameTable(source.schema(), source.table(), uuid,
                        table.headRevision(), table.metadataLocation(), destination.schema(), destination.table(), proof);
        publish(context, access, catalog, deadline, action);
    }

    private static Instant deadline(MetaQueryJournalPublisher.InitialQueryEvent binding,
            CoordinatorMetaCatalogAuthority.Access access) {
        var deadline = access.deadline();
        if (binding.admissionExpiry().isBefore(deadline)) deadline = binding.admissionExpiry();
        var expiry = binding.owner().anchor().expiresAt();
        if (expiry.isBefore(deadline)) deadline = expiry;
        access.workflow().limit(deadline);
        return deadline;
    }

    private void publish(StatementExecutionContext context, CoordinatorMetaCatalogAuthority.Access access,
            CatalogSnapshot catalog, Instant deadline, ManagedIcebergCatalogIntentCodec.Action action) {
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        var session = context.session();
        var runtime = access.runtime();
        var workflow = access.workflow();
        var client = runtime.managedIcebergCatalogAuthority();
        var name = catalog.name();
        var intent = client.intent(access.tenant(), access.principal(), name, catalog.incarnationId(),
                catalog.revision(), action);
        CoordinatorMetaSqlSessionAdmission.attestIcebergDdl(session.sqlSessionAdmission().orElseThrow(),
                runtime.sourceIssuerAuthority(), intent, deadline, workflow);
        if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) {
            throw new SecurityException("Managed DDL admission changed");
        }
        projection.requireCurrent(access.tenant(), List.of(catalog));
        access.requireLive();
        var operation = ByteString.copyFrom(HexFormat.of().parseHex(Sha256Digests.sha256Hex(
                "PANGROVA-META-ORIGINAL-ICEBERG-LIFECYCLE-OP-V17\0" + context.queryId())));
        var outcome = client.mutate(intent, operation, deadline, workflow);
        if (outcome instanceof ManagedIcebergCatalogAuthorityClient.Denied) {
            throw new AuthorizationDeniedException("Managed DDL authority was revoked");
        }
        if (outcome instanceof ManagedIcebergCatalogAuthorityClient.Conflict) {
            throw new CatalogBackendException("Managed table binding or head changed");
        }
        if (!(outcome instanceof ManagedIcebergCatalogAuthorityClient.Committed)) {
            throw new CatalogBackendException("Managed table DDL outcome is unconfirmed");
        }
    }
}
