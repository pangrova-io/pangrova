package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService.PaimonSourceAuthority;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.table.api.provider.TableControlRegistrationTransaction;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.planner.metadata.TableDeclarationCompiler;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.table.api.ownership.TableControlStore;
import org.pangrova.table.api.identity.CatalogDeploymentIdentity;
import org.pangrova.table.config.TableControlSettings;
import org.pangrova.table.registration.TableRegistrations;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.ExternalIcebergReadDiscovery;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCatalogAuthority;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionAuthority;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonServingCatalog;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonRetainedPublications;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonFrozenMemberPages;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonAppendSelection;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;
import org.pangrova.types.value.TypedRow;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Trusted bundled coordinator composition for the sole Paimon catalog authority. Its private calls
 * are not registered as public DDL, query or Worker routes. The database and credential resolver
 * are borrowed from the metadata owner; every SDK session owns its own scoped filesystem providers.
 */
@Internal
public final class PaimonAuthoritativeCatalogFactory {
    private final DataSource data;
    private final SecretResolver secrets;
    private final PaimonCatalogFormat format;
    private final org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification mow;
    private final org.pangrova.protocol.catalog.PaimonCompactionAuthority.DynamicHashQualification dynamicHash;
    private final org.pangrova.protocol.catalog.PaimonCompactionAuthority.LookupMorQualification lookupMor;
    private final JdbcPaimonCatalogAuthority.Security security;
    private final JdbcPaimonRetainedPublications retained;
    private final PostgresCatalogDeploymentRepository catalogs;
    private final TableControlRegistrationTransaction registrations;
    private final AntlrSqlParser createParser = new AntlrSqlParser();

    private PaimonAuthoritativeCatalogFactory(DataSource data, SecretResolver secrets,
            CurrentModelAuthority models, PaimonCatalogFormat format,
            TableControlRegistrationTransaction registrations,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification mow,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.DynamicHashQualification dynamicHash,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.LookupMorQualification lookupMor) {
        this.lookupMor = Objects.requireNonNull(lookupMor);
        this.dynamicHash = Objects.requireNonNull(dynamicHash);
        this.mow = Objects.requireNonNull(mow);
        this.data = Objects.requireNonNull(data);
        this.secrets = Objects.requireNonNull(secrets);
        this.format = Objects.requireNonNull(format);
        this.registrations = Objects.requireNonNull(registrations);
        security = new JdbcPaimonCatalogAuthority.Security(new JdbcExecutionTransactionFence(), models,
                CoordinatorTableWriteAuthority.create(), format::verifyTarget, format::verifyPlannedAppend);
        retained = new JdbcPaimonRetainedPublications(data);
        catalogs = new PostgresCatalogDeploymentRepository(data);
    }

    /** Compose the qualified bundled format selected by the Coordinator's role inventory. */
    public static Optional<PaimonAuthoritativeCatalogFactory> create(DataSource data, SecretResolver secrets,
            CurrentModelAuthority models, Optional<PaimonCatalogFormat> installed, TableControlStore control) {
        return create(data, secrets, models, installed, control,
                org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification.NONE,
                org.pangrova.protocol.catalog.PaimonCompactionAuthority.DynamicHashQualification.NONE,
                org.pangrova.protocol.catalog.PaimonCompactionAuthority.LookupMorQualification.NONE);
    }

    static Optional<PaimonAuthoritativeCatalogFactory> create(DataSource data, SecretResolver secrets,
            CurrentModelAuthority models, Optional<PaimonCatalogFormat> installed, TableControlStore control,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.MowQualification mow,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.DynamicHashQualification dynamicHash,
            org.pangrova.protocol.catalog.PaimonCompactionAuthority.LookupMorQualification lookupMor) {
        if (installed.isEmpty()) return Optional.empty();
        if (!(control instanceof TableControlRegistrationTransaction registrations)) {
            throw new IllegalStateException("Authoritative Paimon requires the installed atomic table registry");
        }
        return Optional.of(new PaimonAuthoritativeCatalogFactory(data, secrets, models, installed.orElseThrow(),
                registrations, mow, dynamicHash, lookupMor));
    }

    /** Compose ordinary serving handles with the actual installed private declaration verifier. */
    public static ConnectorHandleFactory withPrivateMetadata(ConnectorHandleFactory serving,
            Optional<PaimonAuthoritativeCatalogFactory> authoritative) {
        Objects.requireNonNull(serving);
        Objects.requireNonNull(authoritative);
        return new ConnectorHandleFactory() {
            @Override public CatalogHandle create(CatalogDescriptor descriptor) {
                return serving.create(descriptor);
            }

            @Override public CatalogDescriptor sealForPublication(CatalogDescriptor descriptor) {
                return serving.sealForPublication(descriptor);
            }

            @Override
            public Optional<ExternalIcebergReadDiscovery> externalIcebergReadDiscovery(CatalogDescriptor descriptor) {
                return serving.externalIcebergReadDiscovery(descriptor);
            }

            @Override
            public Optional<org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery>
                    externalRegistrationReadDiscovery(CatalogDescriptor descriptor) {
                return serving.externalRegistrationReadDiscovery(descriptor);
            }

            @Override public void verifyPrivateMetadata(CatalogDescriptor descriptor) {
                if (descriptor.storageContract() != null) serving.sealForPublication(descriptor);
                authoritative.orElseThrow(() -> new IllegalStateException("No installed Paimon metadata authority"))
                        .verifyPrivateMetadata(descriptor);
            }
        };
    }

    /** Verify an exact persisted declaration without constructing a serving connector or reading objects. */
    private void verifyPrivateMetadata(CatalogDescriptor descriptor) {
        if (descriptor.deploymentUse() != CatalogDeploymentUse.PRIVATE_RETAINED_METADATA) {
            throw new IllegalArgumentException("Expected an explicit private retained metadata declaration");
        }
        var persisted = catalogs.getCatalogDescriptor(descriptor.name()).orElseThrow(
                () -> new IllegalStateException("Authoritative Paimon catalog is unavailable"));
        if (!descriptor.equals(persisted)) {
            throw new IllegalStateException("Authoritative Paimon catalog deployment changed");
        }
        requireStorageDescriptor(persisted);
    }

    /** Borrow the enrolled publication authority for durable Dataset ownership. */
    public PaimonSourceAuthority datasetSourceAuthority() {
        return new DatasetAuthority();
    }

    private final class DatasetAuthority implements PaimonSourceAuthority {
        @Override public PaimonRetainedPublication.ObservedMetadata observe(SourceCatalogDeployment deployment,
                String tenant, String schema, String table, long snapshot) {
            var serving = servingDatasetCatalog(deployment);
            if (serving.isPresent()) {
                var key = new SourceTableKey(tenant, new SchemaTableName(schema, table));
                var source = serving.orElseThrow().select(key, java.util.OptionalLong.of(snapshot)).orElseThrow(
                        () -> new IllegalStateException("Paimon Dataset source is not an active managed table"));
                return new PaimonRetainedPublication.ObservedMetadata(source.publication(),
                        format.metadataSelection(source.publication(), source.seed()));
            }
            return open(deployment).observeMetadata(tenant, schema, table, snapshot);
        }

        @Override public void pin(PaimonRetainedPublication publication, SnapshotPinOwner owner) {
            var datasetOwner = owner.requireTrainingDataset();
            var deployment = publication.root().deployment();
            var serving = servingDatasetCatalog(deployment);
            if (serving.isPresent()) serving.orElseThrow().pin(publication, datasetOwner);
            else open(deployment).pin(publication, datasetOwner);
        }

        @Override public PaimonRetainedPublication restore(PaimonRetainedPublication.Reference reference,
                SnapshotPinOwner owner) {
            return open(reference.deployment()).restore(reference, owner.requireTrainingDataset());
        }

        @Override public ConnectorReadSelection inspect(PaimonRetainedPublication.Reference reference,
                SnapshotPinOwner owner, Runnable checkpoint, Consumer<PaimonRetainedFileRead> visitor)
                throws Exception {
            checkpoint.run();
            return open(reference.deployment()).inspect(reference, owner.requireTrainingDataset(),
                    checkpoint, visitor);
        }

        @Override public void revoke(String tenant, DatasetSourceHold hold) {
            revokeDatasetSource(tenant, hold);
        }
    }

    /** Reconstruct the original V35 declaration and V180 accepted receipt; never resolve current names for release. */
    private void revokeDatasetSource(String tenant, DatasetSourceHold hold) {
        var owner = SnapshotPinOwner.fromId(hold.owner()).requireTrainingDataset();
        if (!owner.id().equals(hold.owner())) {
            throw new IllegalArgumentException("Expected a canonical Training Dataset snapshot owner");
        }
        var source = hold.source();
        if (!ConnectorFormat.PAIMON.formatName().equals(source.format())
                || !UUID.fromString(source.uuid()).toString().equals(source.uuid())) {
            throw new IllegalStateException("Expected an exact retained Paimon source for revocation");
        }
        long snapshot = Long.parseLong(source.snapshot());
        if (!Long.toString(snapshot).equals(source.snapshot())) {
            throw new IllegalStateException("Expected a canonical retained Paimon snapshot");
        }
        var accepted = retained.resolveAccepted(UUID.fromString(source.uuid()), snapshot, hold.readIdentity());
        var root = accepted.root();
        var original = root.deployment();
        var historical = catalogs.findCatalogDescriptorRevision(
                original.catalog(), original.incarnation(), original.revision())
                .orElseThrow(() -> new IllegalStateException("Original Paimon catalog declaration is unavailable"));
        if (!tenant.equals(root.tenant()) || !ConnectorFormat.PAIMON.connectorId().equals(historical.provider())
                || historical.state() != CatalogState.ACTIVE
                || (!historical.allowedTenants().isEmpty() && !historical.allowedTenants().contains(tenant))
                || !source.id().equals(original.catalog() + "." + root.schema() + "." + root.table())
                || !source.location().equals(root.scope().tableRoot())
                || !source.schemaFingerprint().equals(root.schemaFingerprint())
                || !Sha256Digests.matchesSha256(CatalogExecutionBindingFactory.from(historical).toByteArray(),
                        hold.catalogSha256())) {
            throw new IllegalStateException("Paimon original accepted owner differs from the retained Dataset member");
        }
        retained.revoke(accepted, owner);
    }

    private Optional<JdbcPaimonServingCatalog> servingDatasetCatalog(SourceCatalogDeployment deployment) {
        var descriptor = current(deployment);
        return descriptor.deploymentUse() == CatalogDeploymentUse.SERVING
                && "pangrova".equals(descriptor.properties().get("metastore"))
                && descriptor.properties().getOrDefault("warehouse", "").startsWith("s3://")
                ? Optional.of(new JdbcPaimonServingCatalog(data, deployment)) : Optional.empty();
    }

    /** Select one current descriptor only; no mutable external catalog is opened. */
    public Catalog open(SourceCatalogDeployment deployment) {
        requireStorageDescriptor(current(deployment));
        return new Catalog(deployment);
    }

    /** The original TaskRequest carries its immutable parent, never a name-based current selection. */
    OriginalSdkWriteAdmission.PaimonAppend reopenWorkerAdmission(org.pangrova.protocol.v2.TaskRequest request) {
        var binding = request.getExecutionOptions().getWrite().getOutputBinding().getConnector().getCatalog();
        var deployment = new SourceCatalogDeployment(binding.getCatalogName(), binding.getCatalogIncarnationId(),
                binding.getCatalogRevision());
        var descriptor = current(deployment);
        requireStorageDescriptor(descriptor);
        var tenant = request.getSecurity().getTenantId();
        if (descriptor.deploymentUse() != CatalogDeploymentUse.SERVING
                || !"pangrova".equals(descriptor.properties().get("metastore"))
                || tenant.isBlank() || (!descriptor.allowedTenants().isEmpty()
                        && !descriptor.allowedTenants().contains(tenant))
                || !CatalogExecutionBindingFactory.from(descriptor).equals(binding)) {
            throw new IllegalArgumentException("Original Paimon task catalog differs from its serving deployment");
        }
        var declaration = descriptor.sourceDeclaration();
        return format.reopenWorkerAdmission(request, declaration);
    }

    /** Worker control borrows the exact serving catalog authority; no publication port is exported. */
    org.pangrova.protocol.catalog.PaimonCompactionAuthority.WorkerAccess stageAccess(
            SourceCatalogDeployment deployment) {
        var descriptor = current(deployment);
        requireStorageDescriptor(descriptor);
        if (descriptor.deploymentUse() != CatalogDeploymentUse.SERVING
                || !"pangrova".equals(descriptor.properties().get("metastore"))) {
            throw new IllegalArgumentException("Compaction stage requires an authoritative serving Paimon catalog");
        }
        var authority = new org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionAuthority(
                data, deployment);
        return authority::openIssuedStage;
    }

    /** Exact catalog/tenant qualification of retained original publication, without acquiring a new lease. */
    Optional<PreparedRecovery> preparedRecovery(
            org.pangrova.table.api.ownership.TableControlRecord table,
            org.pangrova.table.api.maintenance.TableMaintenanceRun run,
            CoordinatorCompactionDeployment.PreparedRecoveryPolicy qualification) {
        return recoveryTarget(table, run, qualification, false).map(target ->
                (claim, lease, checkpoint) -> target.authority().recoverPreparedPublication(target.key(), run.actor(),
                        target.original(), recoveryGrant(claim, lease), format).isPresent());
    }

    Optional<PreparedRecovery> metadataPreparationRecovery(
            org.pangrova.table.api.ownership.TableControlRecord table,
            org.pangrova.table.api.maintenance.TableMaintenanceRun run,
            CoordinatorCompactionDeployment.PreparedRecoveryPolicy qualification) {
        return recoveryTarget(table, run, qualification, true).map(target ->
                (claim, lease, checkpoint) -> target.authority().recoverUnstartedPublication(target.key(), run.actor(),
                        target.original(), recoveryGrant(claim, lease), target.admitted().budget(), format,
                        () -> resolved(target.descriptor(), target.key().tenant()), mow, checkpoint).isPresent());
    }

    private record RecoveryTarget(org.pangrova.connector.api.metadata.SourceTableKey key,
            org.pangrova.connector.api.metadata.ConnectorMaintenanceRun original,
            org.pangrova.coordinator.query.statement.WorkerCompactionRunAdmission admitted,
            CatalogDescriptor descriptor,
            org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionAuthority authority) {}

    private Optional<RecoveryTarget> recoveryTarget(
            org.pangrova.table.api.ownership.TableControlRecord table,
            org.pangrova.table.api.maintenance.TableMaintenanceRun run,
            CoordinatorCompactionDeployment.PreparedRecoveryPolicy qualification, boolean metadataPreparation) {
        if (!ConnectorFormat.PAIMON.formatName().equals(table.format()) || table.catalogIncarnationId() == null
                || table.catalogRevision() == null || !table.tableId().equals(run.tableId())) {
            return Optional.empty();
        }
        var deployment = new SourceCatalogDeployment(table.catalog(), table.catalogIncarnationId(),
                table.catalogRevision());
        var available = exactRecoveryDeployment(catalogs.getCatalogDescriptor(deployment.catalog()), deployment);
        // An old catalog incarnation cannot publish through its replacement. Let HA yield and keep the original
        // preparation intact rather than occupying a recovered slot with a deterministic lookup failure.
        if (available.isEmpty()) return Optional.empty();
        var descriptor = available.orElseThrow();
        var binding = org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor);
        String tenant = run.details().get("maintenance_tenant");
        if (tenant == null || tenant.isBlank() || !qualification.qualifies(binding, tenant)
                || (metadataPreparation && !qualification.qualifiesMetadataPreparation(binding, tenant))) {
            return Optional.empty();
        }
        var admitted = org.pangrova.coordinator.query.statement.WorkerCompactionRunAdmission.reopen(run);
        if (!org.pangrova.common.crypto.Sha256Digests.equalSha256(admitted.catalogSha256(),
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(binding.toByteArray()))) {
            return Optional.empty();
        }
        var key = new org.pangrova.connector.api.metadata.SourceTableKey(tenant,
                new SchemaTableName(table.schema(), table.table()));
        var original = new org.pangrova.connector.api.metadata.ConnectorMaintenanceRun(run.tableId(),
                run.runId(), run.details().get("lease_holder"), Long.parseLong(run.details().get("lease_epoch")),
                run.versionBefore());
        return Optional.of(new RecoveryTarget(key, original, admitted, descriptor, recoveryAuthority(deployment)));
    }

    JdbcPaimonCompactionAuthority recoveryAuthority(SourceCatalogDeployment deployment) {
        return new JdbcPaimonCompactionAuthority(data, deployment, dynamicHash, lookupMor);
    }

    private static org.pangrova.protocol.catalog.PaimonHostCompactionAuthority.PublicationRecoveryGrant recoveryGrant(
            org.pangrova.execution.api.ownership.ExecutionAnchor claim,
            org.pangrova.coordination.api.lease.LeaseEntry lease) {
        return new org.pangrova.protocol.catalog.PaimonHostCompactionAuthority.PublicationRecoveryGrant(
                claim, lease.holderId(), lease.epoch());
    }

    @FunctionalInterface
    interface PreparedRecovery {
        boolean publish(org.pangrova.execution.api.ownership.ExecutionAnchor claim,
                org.pangrova.coordination.api.lease.LeaseEntry successor, Runnable checkpoint);
    }

    private static void requireStorageDescriptor(CatalogDescriptor descriptor) {
        CatalogStorageRoutingContract.validateRaw(descriptor.provider(), descriptor.properties());
        var root = descriptor.properties().getOrDefault("warehouse", "");
        if (!root.startsWith("s3://") && !root.startsWith("oss://")) {
            throw new IllegalArgumentException("Expected an exclusive Paimon object-storage warehouse");
        }
    }

    private CatalogDescriptor current(SourceCatalogDeployment deployment) {
        var descriptor = catalogs.getCatalogDescriptor(deployment.catalog()).orElseThrow(
                () -> new IllegalStateException("Authoritative Paimon catalog is unavailable"));
        if (!matchesDeployment(descriptor, deployment)) {
            throw new IllegalStateException("Authoritative Paimon catalog deployment changed");
        }
        return descriptor;
    }

    static Optional<CatalogDescriptor> exactRecoveryDeployment(Optional<CatalogDescriptor> descriptor,
            SourceCatalogDeployment deployment) {
        return descriptor.filter(value -> matchesDeployment(value, deployment));
    }

    private static boolean matchesDeployment(CatalogDescriptor descriptor, SourceCatalogDeployment deployment) {
        return descriptor.name().equals(deployment.catalog())
                && ConnectorFormat.PAIMON.connectorId().equals(descriptor.provider())
                && descriptor.state() == CatalogState.ACTIVE
                && descriptor.incarnationId().equals(deployment.incarnation())
                && descriptor.revision() == deployment.revision();
    }

    private Map<String, String> resolved(CatalogDescriptor descriptor, String tenant) {
        var properties = new java.util.HashMap<String, String>();
        descriptor.providerProperties().forEach((key, value) ->
                properties.put(key, SecretTemplates.resolve(secrets, value, tenant)));
        CatalogStorageRoutingContract.validateResolved(descriptor.provider(), descriptor.properties(), properties);
        return Map.copyOf(properties);
    }

    public record Created(PaimonRetainedPublication.Root root, UUID revision) {}

    /** The immutable planner result is issued only by the actual authoritative catalog. */
    public static final class Planned {
        private final PaimonAppendSelection selection;
        private final byte[] outputWire;

        private Planned(PaimonAppendSelection selection, byte[] outputWire) {
            this.selection = Objects.requireNonNull(selection);
            this.outputWire = outputWire.clone();
        }

        public PaimonRetainedPublication.Root root() { return selection.root(); }
        public UUID revision() { return selection.revision(); }
        public long snapshot() { return selection.snapshot(); }
        public byte[] outputWire() { return outputWire.clone(); }
        public PaimonInitialSchema seed() { return selection.seed(); }
    }

    /** Bound to the exact deployment; borrowed by its trusted metadata owner. */
    public final class Catalog {
        private final SourceCatalogDeployment deployment;
        private final JdbcPaimonCatalogAuthority jdbc;

        private Catalog(SourceCatalogDeployment deployment) {
            this.deployment = deployment;
            jdbc = new JdbcPaimonCatalogAuthority(data, deployment, security);
        }

        /**
         * Post-admission metadata operation, like the managed-source create port. No external object
         * is registered or adopted. The owner reserves a new physical table root and immutable SDK declaration.
         */
        public Created create(StatementExecutionContext context) {
            var session = Objects.requireNonNull(context.session(), "live statement session");
            var state = Objects.requireNonNull(context.stateMachine(), "live statement state");
            var actor = session.userIdentity();
            var owner = state.journalGrant();
            if (!foregroundCreate(session) || !state.isOwnedBy(actor.principal()) || !state.hasJournalOwnership()
                    || owner == null || !context.queryId().equals(session.queryId())
                    || !context.queryId().equals(owner.executionId())
                    || !session.tenantId().equals(state.getTenantId()) || !state.hasConnectorAuthority()
                    || session.queryAuthority().orElse(null) != state.connectorAuthority()
                    || !TableControlSettings.fromSystemProperties().enabled()) {
                throw new SecurityException("Authoritative Paimon CREATE requires its exact live foreground statement");
            }
            try (var operation = state.connectorAuthority().enterOperation()) {
                String sql = state.getSql();
                if (sql == null || !(createParser.parse(sql) instanceof CreateTableStatement statement)
                        || !ordinaryCreate(statement)) {
                    throw new IllegalArgumentException("Expected one explicit ordinary Paimon CREATE TABLE statement");
                }
                var target = SessionTableNames.resolveTableRef(statement.tableName().parts(), session);
                if (!deployment.catalog().equals(target.catalog())) {
                    throw new SecurityException("Original CREATE belongs to another catalog");
                }
                var definition = TableDeclarationCompiler.compile(new SchemaTableName(target.schema(), target.table()),
                        statement);
                return createAdmitted(owner, actor, session.tenantId(), sql, definition);
            }
        }

        Runnable prepareColumnAddition(StatementExecutionContext context, TableIdentity identity) {
            var session = Objects.requireNonNull(context.session(), "live statement session");
            var state = Objects.requireNonNull(context.stateMachine(), "live statement state");
            var owner = state.journalGrant();
            var actor = session.userIdentity();
            if (!foregroundCreate(session) || !state.isOwnedBy(actor.principal()) || !state.hasJournalOwnership()
                    || owner == null || !context.queryId().equals(session.queryId())
                    || !context.queryId().equals(owner.executionId())
                    || !session.tenantId().equals(state.getTenantId()) || !state.hasConnectorAuthority()
                    || session.queryAuthority().orElse(null) != state.connectorAuthority()
                    || !TableControlSettings.fromSystemProperties().enabled()
                    || !ConnectorFormat.PAIMON.formatName().equals(identity.format())) {
                throw new SecurityException("Paimon ADD COLUMN requires its original live foreground owner");
            }
            try (var operation = state.connectorAuthority().enterOperation()) {
                String sql = state.getSql();
                if (sql == null || !(createParser.parse(sql)
                        instanceof org.pangrova.parser.api.ast.statement.AlterTableStatement.AddColumn add)
                        || add.tableName().parts().size() != 3 || add.defaultValue().isPresent()
                        || add.embeddingSpec().isPresent() || !canonicalName(add.columnName())
                        || !"BIGINT".equals(add.columnTypeAsString())) {
                    throw new IllegalArgumentException("Expected a fully qualified Paimon ADD COLUMN name BIGINT");
                }
                var target = SessionTableNames.resolveTableRef(add.tableName().parts(), session);
                if (!deployment.catalog().equals(target.catalog())) {
                    throw new SecurityException("Paimon ALTER belongs to another catalog");
                }
                var key = new org.pangrova.connector.api.metadata.SourceTableKey(session.tenantId(),
                        new SchemaTableName(target.schema(), target.table()));
                // A rejected statement must not leave an UNKNOWN index operation interlocking this table.
                var planned = jdbc.planningInput(key.tenant(), UUID.fromString(identity.formatTableUuid()));
                var root = planned.root();
                if (root.schemaId() != 0 || !root.schema().equals(target.schema())
                        || !root.table().equals(target.table()) || !root.scope().tableRoot().equals(identity.location())
                        || !root.schemaFingerprint().equals(identity.schemaFingerprint())
                        || !root.scope().equals(format.scope(planned.declaration().properties(),
                                root.scope().tableRoot()))) {
                    throw new IllegalArgumentException("Paimon ADD COLUMN requires its original enrolled root");
                }
                var next = format.addUnpublishedBigint(root, planned.seed(), add.columnName());
                return () -> {
                    try (var mutation = state.connectorAuthority().enterOperation()) {
                        jdbc.evolveUnpublished(owner, actor, sql, key, identity, planned, next, connection -> {
                            var subject = JdbcRoleStore.read(connection, actor.principal(), actor.groups());
                            DynamicRbacAccessControl.requireTableGrant(actor, subject.grants(), deployment.catalog(),
                                    root.schema(), root.table(), Privilege.ALTER);
                        });
                    }
                };
            }
        }

        private static boolean foregroundCreate(org.pangrova.query.api.session.QuerySession session) {
            return session.userIdentity() != null && session.tenantId() != null && !session.tenantId().isBlank()
                    && !session.internalMaterializationExecution() && session.stageImportWrite().isEmpty()
                    && session.snapshotReadFence().isEmpty() && session.sourceSnapshots().isEmpty()
                    && session.sourceIncrementalRanges().isEmpty() && session.queryAuthority().isPresent();
        }

        private static boolean ordinaryCreate(CreateTableStatement statement) {
            return statement.tableName().parts().size() == 3 && !statement.ifNotExists()
                    && statement.sortColumns().isEmpty()
                    && (statement.primaryKeyColumns().isEmpty()
                            ? !statement.properties().containsKey("primary-key")
                            : new java.util.HashSet<>(statement.primaryKeyColumns()).size()
                                    == statement.primaryKeyColumns().size()
                                && (!statement.properties().containsKey("primary-key")
                                    || String.join(",", statement.primaryKeyColumns()).equals(
                                            statement.properties().get("primary-key"))))
                    && !statement.useZOrder() && statement.comment().isEmpty()
                    && statement.columns().stream().allMatch(column ->
                            (column.nullable() || statement.primaryKeyColumns().contains(column.name()))
                            && column.defaultValue().isEmpty() && column.embeddingSpec().isEmpty());
        }

        private Created createAdmitted(ExecutionAnchor owner, UserIdentity actor, String tenant, String sql,
                ConnectorTableMetadata definition) {
            var descriptor = current(deployment);
            var name = definition.table();
            if (!canonicalName(name.schema()) || !canonicalName(name.table())) {
                throw new IllegalArgumentException("Expected canonical private Paimon table names");
            }
            UUID table = UUID.randomUUID();
            String root = descriptor.properties().get("warehouse").replaceAll("/+$", "") + "/pg-" + table;
            var seed = format.initialSchema(definition, root);
            // The format has already validated the complete managed S3 LOOKUP declaration.
            // Its new level-zero rows are visible without merge-on-write maintenance.
            if ("true".equals(definition.properties().get("deletion-vectors.enabled"))
                    && !"lookup".equals(definition.properties().get("changelog-producer"))
                    && !mow.qualifies(descriptor.sourceDeclaration(), tenant)) {
                throw new IllegalArgumentException("Paimon write-only MOW requires a qualified compaction deployment");
            }
            var catalog = resolved(descriptor, tenant);
            var source = new PaimonRetainedPublication.Root(deployment, tenant, table, "main", name.schema(),
                    name.table(), format.scope(catalog, root), 0, seed.fingerprint());
            UUID revision = jdbc.createInitial(owner, actor, sql, source, seed, (declaration, expected) -> {
                if (!expected.scope().equals(format.scope(declaration.properties(), expected.scope().tableRoot()))) {
                    throw new SecurityException("Paimon table registration differs from the current catalog route");
                }
            }, initialRegistration());
            return new Created(source, revision);
        }

        private JdbcPaimonCatalogAuthority.InitialRegistration initialRegistration() {
            return new JdbcPaimonCatalogAuthority.InitialRegistration() {
                @Override public void authorize(java.sql.Connection connection, PaimonRetainedPublication.Root root,
                        UserIdentity actor) throws java.sql.SQLException {
                    var subject = JdbcRoleStore.read(connection, actor.principal(), actor.groups());
                    DynamicRbacAccessControl.requireTableGrant(actor, subject.grants(), deployment.catalog(),
                            root.schema(), root.table(), Privilege.CREATE_TABLE);
                }

                @Override public void register(java.sql.Connection connection, PaimonRetainedPublication.Root root,
                        UserIdentity actor) throws java.sql.SQLException {
                    var identity = new TableIdentity(ConnectorFormat.PAIMON.formatName(),
                            root.tableUuid().toString(), root.scope().tableRoot(),
                            root.schemaFingerprint());
                    var record = TableRegistrations.freshCreatedRecord(deployment.catalog(), root.schema(),
                            root.table(), actor.principal(), identity, java.time.Instant.now(),
                            new CatalogDeploymentIdentity(deployment.incarnation(), deployment.revision()),
                            root.tenant());
                    registrations.insertFresh(connection, record);
                }
            };
        }

        /** Planning after ordinary metadata authorization; the existing journal seals these exact output bytes. */
        public Planned planAppend(String tenant, UUID table) {
            var input = jdbc.planAppendInput(tenant, table);
            var selection = input.selection();
            if (!selection.root().scope().equals(format.scope(input.declaration().properties(),
                    selection.root().scope().tableRoot()))) {
                throw new SecurityException("Paimon planned source differs from its immutable route");
            }
            byte[] wire = format.planOutput(input.declaration(), selection);
            return new Planned(selection, wire);
        }

        /**
         * First dispatch of an ordinary, already authorized connector allocation. The current catalog may confirm
         * its original parent or reject it, never substitute a new head, file prefix or output payload.
         * An issued retry must reopen its original journal instead.
         */
        public Planned bindAppend(String tenant, UUID table, org.pangrova.protocol.v2.WriteOutputBinding original) {
            var input = jdbc.planAppendInput(tenant, table);
            format.requireOriginalOutput(input.declaration(), input.selection(), original);
            return new Planned(input.selection(), original.toByteArray());
        }

        /** The live planner may pass this query-bound allocation to its ordinary write cohort. */
        public org.pangrova.execution.authority.OriginalSdkWritePlan dispatchPlan(ExecutionAnchor owner,
                Planned planned) {
            requireDeployment(planned.root().deployment());
            return new org.pangrova.execution.authority.OriginalSdkWritePlan(owner, planned.root().tenant(),
                    com.google.protobuf.ByteString.copyFrom(planned.outputWire()),
                    request -> allocateWorker(planned, request), format.requiresSingleIssuedWriter(planned.seed()));
        }

        /** Private original allocation for the shared durable dispatcher, never a second latest-table selection. */
        public OriginalSdkWriteAdmission.PaimonAppend allocateWorker(
                Planned planned, org.pangrova.protocol.v2.TaskRequest request) {
            requireDeployment(planned.root().deployment());
            var descriptor = current(deployment);
            var declaration = descriptor.sourceDeclaration();
            if (!planned.root().tenant().equals(request.getSecurity().getTenantId())
                    || (!declaration.allowedTenants().isEmpty()
                            && !declaration.allowedTenants().contains(planned.root().tenant()))
                    || !java.util.Arrays.equals(planned.outputWire(),
                            request.getExecutionOptions().getWrite().getOutputBinding().toByteArray())) {
                throw new IllegalArgumentException(
                        "Paimon Worker request differs from the authoritative planned output");
            }
            return format.allocateWorker(request, declaration, planned.selection);
        }

        /** Actual SDK writer with original journal authority; cannot choose its own schema or parent. */
        public PaimonRetainedPublication append(ExecutionAnchor owner, UUID table, Iterator<TypedRow> rows,
                Path drafts) throws Exception {
            var input = jdbc.appendInput(owner, table);
            if (input.replay()) throw new IllegalStateException("Paimon append is already prepared; replay it");
            format.requireSeedOutput(input.intent(), input.seed());
            var authority = jdbc.session(owner);
            var plan = input.plan();
            var callbacks = new PaimonHostCallbacks();
            format.append(plan, input.seed(), callbacks.iterator(rows), callbacks.append(authority),
                    resolved(current(deployment), plan.root().tenant()), drafts,
                    callbacks.publication(request -> jdbc.publishPrepared(owner, request)));
            return jdbc.committedPublication(owner, plan);
        }

        /** Commit the original elected SDK Worker receipts through the same journal and parent CAS. */
        public void finishEmptyMutation(ExecutionAnchor owner, UUID table) { jdbc.finishEmptyMutation(owner, table); }

        /** Exact original zero-row APPEND completes without any SDK data or metadata publication. */
        public void finishEmptyAppend(ExecutionAnchor owner, UUID table) { jdbc.finishEmptyAppend(owner, table); }

        /** Publishes the exact original SDK-authored physical cohort. */
        public PaimonRetainedPublication appendIssued(ExecutionAnchor owner, UUID table, Path drafts) throws Exception {
            var input = jdbc.appendInput(owner, table);
            if (input.replay()) return recoverPrepared(owner, input);
            format.requireSeedOutput(input.intent(), input.seed());
            var plan = input.plan();
            var callbacks = new PaimonHostCallbacks();
            format.appendIssued(plan, input.seed(), callbacks.append(jdbc.session(owner)), resolved(current(deployment),
                    plan.root().tenant()), drafts,
                    callbacks.publication(request -> jdbc.publishPrepared(owner, request)));
            return jdbc.committedPublication(owner, plan);
        }

        /** Only the original journal's immutable preparation can cross an execution fence. */
        boolean replaySealed(ExecutionAnchor owner, UUID table, String fingerprint) {
            var sealed = jdbc.preparedForReplay(owner);
            if (sealed.isEmpty()) return false;
            var proposal = sealed.orElseThrow();
            if (!table.equals(proposal.tableUuid()) || !fingerprint.equals(proposal.fingerprint())) {
                throw new SecurityException("Paimon recovery differs from the sealed write intent");
            }
            try {
                replay(owner, table);
                return true;
            } catch (RuntimeException failure) {
                throw failure;
            } catch (Exception failure) {
                throw new IllegalStateException("Original Paimon SDK replay is unconfirmed", failure);
            }
        }

        /** Uncertain replies replay the original sealed bytes; no schema, rows, provider or fresh write. */
        public PaimonRetainedPublication replay(ExecutionAnchor owner, UUID table) throws Exception {
            var input = jdbc.appendInput(owner, table);
            if (!input.replay()) throw new IllegalStateException("No Paimon prepared append to replay");
            return recoverPrepared(owner, input);
        }

        /** Resume the durable decision before obtaining any storage resources or new SDK drafts. */
        private PaimonRetainedPublication recoverPrepared(ExecutionAnchor owner,
                JdbcPaimonCatalogAuthority.AppendInput input) throws Exception {
            format.requireSeedOutput(input.intent(), input.seed());
            var authority = jdbc.session(owner);
            var callbacks = new PaimonHostCallbacks();
            if (!format.retry(input.plan(), input.originalParent(), callbacks.preparations(authority.preparations()),
                    callbacks.publication(request -> jdbc.publishPrepared(owner, request)))) {
                throw new IllegalStateException("Paimon original catalog parent changed");
            }
            return jdbc.committedPublication(owner, input.plan());
        }

        /**
         * Observe exactly one accepted version after the host caller's protected source authorization.
         * The current head locates only the enrolled root. No provider opens, file read or new owner.
         */
        public PaimonRetainedPublication.ObservedMetadata observeMetadata(String tenant, String schema, String table,
                long snapshot) {
            var observed = jdbc.observeExactMetadata(tenant, schema, table, snapshot);
            var publication = observed.publication();
            requireDeployment(publication.root().deployment());
            var selection = format.metadataSelection(publication, observed.seed());
            current(deployment);
            if (publication.snapshot() != snapshot) {
                throw new IllegalStateException("Paimon exact metadata selection returned a different publication");
            }
            return new PaimonRetainedPublication.ObservedMetadata(publication, selection);
        }

        /** Explicit durable owner admission. It grants no GC or Native execution authority. */
        public void pin(PaimonRetainedPublication publication, SnapshotPinOwner owner) {
            requireDeployment(publication.root().deployment());
            requireEnrolled(publication);
            retained.pin(publication, owner);
        }

        public void revoke(PaimonRetainedPublication publication, SnapshotPinOwner owner) {
            requireDeployment(publication.root().deployment());
            retained.revoke(publication, owner);
        }

        private PaimonRetainedPublication restore(PaimonRetainedPublication.Reference reference,
                SnapshotPinOwner owner) {
            requireDeployment(reference.deployment());
            var publication = retained.restore(reference, owner);
            requireEnrolled(publication);
            current(deployment);
            return publication;
        }

        /** Reopen by the exact durable reference and existing owner, never the current same-name table. */
        public void read(PaimonRetainedPublication.Reference reference, SnapshotPinOwner owner,
                Consumer<TypedRow> consumer) throws Exception {
            var input = retainedInput(reference, owner);
            var callbacks = new PaimonHostCallbacks();
            format.read(input.accepted(), callbacks.iterator(input.members()), input.resolvedCatalog(),
                    callbacks.consumer(proof -> retained.validate(proof, owner)), callbacks.consumer(consumer));
            requireComplete(input, owner);
        }

        /** Read one exact SDK LOOKUP COMPACT under the original durable reader, without acknowledging offsets. */
        public void readLookupChanges(PaimonRetainedPublication.Reference reference, SnapshotPinOwner owner,
                Runnable checkpoint, Consumer<PaimonCatalogFormat.LookupChange> consumer) throws Exception {
            Objects.requireNonNull(consumer);
            checkpoint.run();
            var input = retainedInput(reference, owner, checkpoint, true);
            var callbacks = new PaimonHostCallbacks();
            format.readLookupChanges(input.accepted(), callbacks.iterator(input.members()), input.resolvedCatalog(),
                    callbacks.consumer(proof -> {
                        checkpoint.run();
                        retained.validate(proof, owner);
                    }), callbacks.consumer(consumer));
            checkpoint.run();
            requireComplete(input, owner);
        }

        /**
         * Exact protected schema and accepted per-file membership for private Dataset planning only.
         * The visitor is metadata-only. An incomplete or failed inspection cannot certify coverage or dispatch.
         */
        public ConnectorReadSelection inspect(PaimonRetainedPublication.Reference reference, SnapshotPinOwner owner,
                Consumer<PaimonRetainedFileRead> visitor) throws Exception {
            return inspect(reference, owner, () -> {}, visitor);
        }

        private ConnectorReadSelection inspect(PaimonRetainedPublication.Reference reference, SnapshotPinOwner owner,
                Runnable checkpoint, Consumer<PaimonRetainedFileRead> visitor) throws Exception {
            Objects.requireNonNull(visitor);
            var input = retainedInput(reference, owner, checkpoint, true);
            var publication = input.accepted().accepted();
            var callbacks = new PaimonHostCallbacks();
            var lookup = new PaimonRetainedMemberWindow(key -> retained.memberWindow(publication, owner, key));
            var selection = format.inspectPaged(input.accepted(), callbacks.iterator(input.members()),
                    callbacks.function(lookup::find),
                    input.resolvedCatalog(), input.declaration(),
                    callbacks.consumer(proof -> retained.validate(proof, owner)), callbacks.checkpoint(checkpoint),
                    callbacks.consumer(candidates -> {
                        checkpoint.run();
                        for (var file : retained.requireFiles(publication, owner, candidates)) {
                            checkpoint.run();
                            visitor.accept(file);
                        }
                    }));
            checkpoint.run();
            requireComplete(input, owner);
            checkpoint.run();
            if (!selection.sourceIdentity().equals(reference.readIdentity())
                    || selection.snapshotId().isEmpty() || selection.snapshotId().getAsLong() != reference.snapshot()) {
                throw new IllegalStateException("Paimon retained schema differs from the exact selected publication");
            }
            return selection;
        }

        private record RetainedInput(PaimonAcceptedRequest accepted,
                Iterator<CatalogObjectMembership.Receipt> members,
                SourceCatalogDeclaration declaration, Map<String, String> resolvedCatalog) {
            private RetainedInput {
                Objects.requireNonNull(members);
                resolvedCatalog = Map.copyOf(resolvedCatalog);
            }
        }

        private RetainedInput retainedInput(PaimonRetainedPublication.Reference reference, SnapshotPinOwner owner) {
            return retainedInput(reference, owner, () -> {}, false);
        }

        private RetainedInput retainedInput(PaimonRetainedPublication.Reference reference, SnapshotPinOwner owner,
                Runnable checkpoint, boolean forInspection) {
            checkpoint.run();
            var publication = restore(reference, owner);
            var declaration = requireEnrolled(publication);
            if (publication.memberCount() > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS) {
                throw new IllegalStateException("Paimon retained membership exceeds SDK limits");
            }
            checkpoint.run();
            var accepted = retained.acceptedRequest(publication, owner);
            var members = forInspection ? publication.boundSdkMembers(
                    PaimonFrozenMemberPages.open(publication.memberCount(),
                            (start, limit) -> retained.members(publication, owner, start, limit),
                            checkpoint), checkpoint)
                    : publication.sdkMembers(start -> retained.members(publication, owner, start,
                            PaimonRetainedFileRead.MAX_BATCH), checkpoint);
            return new RetainedInput(accepted, members, declaration,
                    resolved(current(deployment), publication.root().tenant()));
        }

        private void requireComplete(RetainedInput input, SnapshotPinOwner owner) {
            if (input.members().hasNext()) {
                throw new IllegalStateException("Paimon reader did not consume the complete retained membership");
            }
            var publication = input.accepted().accepted();
            retained.validate(publication, owner);
            if (!input.declaration().equals(requireEnrolled(publication))) {
                throw new IllegalStateException("Paimon retained catalog declaration changed during inspection");
            }
            current(deployment);
        }

        private SourceCatalogDeclaration requireEnrolled(PaimonRetainedPublication publication) {
            var expected = publication.root();
            var enrolled = jdbc.observeExactMetadata(expected.tenant(), expected.schema(), expected.table(),
                    publication.snapshot());
            if (!publication.equals(enrolled.publication())) {
                throw new IllegalStateException("Paimon retained root has no exact authoritative enrollment");
            }
            return enrolled.declaration();
        }

        private void requireDeployment(SourceCatalogDeployment expected) {
            if (!deployment.equals(expected)) throw new SecurityException("Paimon retained deployment differs");
        }
    }

    private static boolean canonicalName(String value) {
        return value != null && value.matches("[A-Za-z_][A-Za-z0-9_]{0,127}");
    }
}
