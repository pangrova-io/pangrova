package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.coordinator.enums.WriteRecoveryOutcome;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange;
import org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime;
import org.pangrova.coordinator.query.task.write.OriginalSdkCreateStatement;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.authority.OriginalSdkWritePlan;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergOriginalWriteReads;
import org.pangrova.persistence.catalog.postgresql.source.JdbcWriteCommitObjectAuthority;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergOriginalSdkWriteFormat;
import org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt;
import org.pangrova.protocol.catalog.IcebergEmptyAppendReceipt;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.catalog.IcebergOriginalWriteIntent;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.query.dispatch.StatementExecutionContext;

import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.table.api.identity.CatalogDeploymentIdentity;
import org.pangrova.table.registration.TableRegistrations;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergInitialAuthority;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.catalog.IcebergInitialCreateContract;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.List;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Function;

/** Original durable host role; all SDK classes and physical metadata authoring stay in the private plugin. */
final class IcebergOriginalSdkWriteRuntime implements OriginalSdkWriteRuntime {
    private final IcebergOriginalSdkWriteDeployment deployment;
    private final PluginConnectorHandleFactory plugins;
    private final org.pangrova.security.api.secret.SecretResolver secrets;
    private final CurrentModelAuthority models;
    private final DataSource data;
    private final Function<String, Optional<CatalogDescriptor>> catalogs;
    private final Function<String, Optional<ExecutionAnchor>> currentOwner;
    private final JdbcIcebergOriginalWriteReads reads;

    IcebergOriginalSdkWriteRuntime(IcebergOriginalSdkWriteDeployment deployment,
            PluginConnectorHandleFactory plugins, org.pangrova.security.api.secret.SecretResolver secrets,
            CurrentModelAuthority models, DataSource data, Function<String, Optional<CatalogDescriptor>> catalogs,
            Function<String, Optional<ExecutionAnchor>> currentOwner) {
        this.deployment = Objects.requireNonNull(deployment);
        this.plugins = Objects.requireNonNull(plugins);
        this.secrets = Objects.requireNonNull(secrets);
        this.models = Objects.requireNonNull(models);
        this.data = Objects.requireNonNull(data);
        this.catalogs = Objects.requireNonNull(catalogs);
        this.currentOwner = Objects.requireNonNull(currentOwner);
        reads = new JdbcIcebergOriginalWriteReads(data);
    }

    @Override
    public boolean qualifies(CatalogDescriptor catalog, String tenant) {
        return tenant != null && !tenant.isBlank() && ConnectorFormat.ICEBERG.connectorId().equals(catalog.provider())
                && catalog.state() == CatalogState.ACTIVE && catalog.deploymentUse() == CatalogDeploymentUse.SERVING
                && (catalog.allowedTenants().isEmpty() || catalog.allowedTenants().contains(tenant))
                && deployment.qualification().test(CatalogExecutionBindingFactory.from(catalog), tenant);
    }

    @Override public boolean supportsCreate(CatalogDescriptor catalog, String tenant) { return false; }

    @Override public boolean supportsCreate(CatalogDescriptor catalog, String tenant, StatementExecutionContext context) {
        if (!qualifies(catalog, tenant)) return false;
        var definition = OriginalSdkCreateStatement.capture(catalog, context);
        return definition.isPresent()
                && unchecked(format -> format.supportsInitialSeed(definition.orElseThrow().declaration()));
    }

    @Override
    public OriginalSdkWritePlan prepare(ExecutionAnchor owner, String tenant, CatalogDescriptor descriptor,
            ConnectorOutputTableHandle handle, WriteOutputBinding output) {
        var current = current(descriptor, tenant);
        var selected = parent(current, tenant, handle, OptionalLong.empty());
        return new OriginalSdkWritePlan(owner, tenant, output.toByteString(), request ->
                unchecked(format -> format.allocateWorker(request, selected.declaration(), selected.parent())),
                false, unchecked(IcebergOriginalSdkWriteFormat::requiredWorkerHeapBytes));
    }

    IcebergOriginalReadExchange readExchange(Function<String, SubmitTaskRequest> requests,
            Function<String, String> workers) {
        return new IcebergOriginalReadExchange(requests, workers, this::reopenTask, reads,
                deployment.cdcQualified() ? Optional.of(this::reopenCdcTask) : Optional.empty());
    }

    private OriginalSdkWriteAdmission.Iceberg reopenTask(TaskRequest task) {
        var output = task.getExecutionOptions().getWrite().getOutputBinding();
        if (!output.hasConnector()) throw new IllegalArgumentException("Original Iceberg task has no connector output");
        var binding = output.getConnector().getCatalog();
        var tenant = task.getSecurity().getTenantId();
        var descriptor = catalogs.apply(binding.getCatalogName()).orElseThrow();
        var current = current(descriptor, tenant);
        if (!CatalogExecutionBindingFactory.from(current).equals(binding)) {
            throw new IllegalArgumentException("Original Iceberg task differs from its exact catalog revision");
        }
        return unchecked(format -> format.reopenWorker(task, current.sourceDeclaration()));
    }

    long cdcSpoolLimit() { return deployment.cdcQualified() ? deployment.spoolLimit() : 0L; }

    boolean canPublishCdc(String catalog, String tenant, ConnectorOutputTableHandle handle) {
        return deployment.cdcQualified() && handle.requiresOriginalSdkPublication()
                && java.util.List.of("INSERT", "MERGE").contains(handle.writeMode())
                && catalogs.apply(catalog).filter(descriptor -> qualifies(descriptor, tenant)).isPresent();
    }

    boolean qualifiedCdcTask(TaskRequest request) {
        if (!deployment.cdcQualified()
                || request.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_CDC_INGEST
                || !request.getCdcIngest().getWrite().hasConnector()) return false;
        var binding = request.getCdcIngest().getWrite().getConnector().getCatalog();
        return catalogs.apply(binding.getCatalogName()).filter(descriptor ->
                qualifies(descriptor, request.getSecurity().getTenantId())
                        && CatalogExecutionBindingFactory.from(descriptor).equals(binding)).isPresent()
                && unchecked(format -> format.recognizesCdc(request));
    }

    void commitCdc(ExecutionAnchor owner, ConnectorOutputTableHandle output, WriteCommitEntry intent) {
        var descriptor = catalogs.apply(intent.catalogName()).orElseThrow();
        if (!canPublishCdc(intent.catalogName(), intent.tenantId(), output)
                || intent.cdcSource() == null || !sameOwner(owner, intent)) {
            throw new IllegalStateException("Original Iceberg CDC publication role or owner differs");
        }
        publish(owner, descriptor, output, intent);
    }

    Optional<OriginalSdkWriteAdmission> originalCdc(TaskRequest request) {
        if (!deployment.cdcQualified() || !request.getCdcIngest().getWrite().hasConnector()) return Optional.empty();
        var binding = request.getCdcIngest().getWrite().getConnector().getCatalog();
        var tenant = request.getSecurity().getTenantId();
        var descriptor = catalogs.apply(binding.getCatalogName()).orElse(null);
        if (descriptor == null || !qualifies(descriptor, tenant)) return Optional.empty();
        var selected = current(descriptor, tenant);
        if (!CatalogExecutionBindingFactory.from(selected).equals(binding)) {
            throw new IllegalArgumentException("Original Iceberg CDC task differs from its exact catalog revision");
        }
        return unchecked(format -> format.recognizesCdc(request)
                ? Optional.of(format.reopenCdcWorker(request, selected.sourceDeclaration())) : Optional.empty());
    }

    private OriginalSdkWriteAdmission.IcebergCdc reopenCdcTask(TaskRequest task) {
        return (OriginalSdkWriteAdmission.IcebergCdc) originalCdc(task).orElseThrow(
                () -> new IllegalArgumentException("Original Iceberg CDC Coordinator role not qualified"));
    }

    @Override public void create(CatalogDescriptor descriptor, StatementExecutionContext context) {
        var session = context.session();
        String tenant = session.tenantId();
        var catalog = current(descriptor, tenant);
        var statement = OriginalSdkCreateStatement.capture(catalog, context).orElseThrow(
                () -> new IllegalArgumentException("Expected exact original ordinary Iceberg CREATE"));
        var definition = statement.declaration();
        var state = context.stateMachine();
        try (var operation = state.connectorAuthority().enterOperation(); var sdk = acquireFormat()) {
            if (!unchecked(sdk, format -> format.supportsInitialSeed(definition))) {
                throw new IllegalArgumentException(
                        "Initial Iceberg declaration is outside the qualified ordinary shape");
            }
            var owner = state.journalGrant();
            var actor = session.userIdentity();
            var declaration = catalog.sourceDeclaration();
            var seed = unchecked(sdk, format -> format.initialSeed(declaration, definition));
            var name = definition.table();
            var control = TableRegistrations.freshCreatedRecord(catalog.name(), name.schema(), name.table(),
                    actor.principal(), seed.identity(), Instant.now(),
                    new CatalogDeploymentIdentity(catalog.incarnationId(), catalog.revision()), tenant)
                    .toBuilder().state(TableControlState.QUARANTINED).build();
            var receipt = statement.receipt();
            byte[] binding = new IcebergInitialCreateContract(control.tableId(), seed).encode();
            String mode = OriginalSdkCreateStatement.MODE;
            String table = name.schema() + "." + name.table();
            String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(
                    owner.executionId(), tenant, catalog.name(), table, mode, -1, binding,
                    actor.principal(), receipt, null, null), List.of());
            var intent = new WriteCommitEntry(owner.executionId(), catalog.name(), table, WriteCommitState.PENDING,
                    System.currentTimeMillis(), List.of(), mode, fingerprint, tenant, actor.principal(), receipt,
                    -1, binding, fingerprint, owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(),
                    null, null, null);
            var authority = initialAuthority(declaration);
            var registration = initialRegistration(actor, control);
            JdbcIcebergInitialAuthority.SeedCheck check = (actual, frozen) -> unchecked(sdk, format -> {
                format.requireInitialSeed(actual, frozen);
                return null;
            });
            var prepared = authority.prepare(owner, actor, state.getSql(), intent, registration, check);
            var result = completeInitial(owner, declaration, catalog, prepared, authority, registration, check, sdk);
            if (result != WriteRecoveryOutcome.COMMITTED) {
                throw new IllegalStateException("Original Iceberg CREATE metadata decision remains unconfirmed");
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Original Iceberg CREATE metadata decision is unconfirmed", failure);
        }
    }

    @Override public boolean supportsCreateRecovery(CatalogDescriptor catalog, WriteCommitEntry intent) {
        return qualifies(catalog, intent.tenantId())
                && OriginalSdkCreateStatement.MODE.equals(intent.writeMode())
                && intent.copyFile() == null && intent.cdcSource() == null && intent.baseSnapshotId() == -1;
    }

    @Override public WriteRecoveryOutcome recoverCreate(CatalogDescriptor descriptor, WriteCommitEntry intent,
            long claimedToken) {
        if (!supportsCreateRecovery(descriptor, intent)) return WriteRecoveryOutcome.QUARANTINED;
        var owner = currentOwner.apply(intent.queryId()).orElse(null);
        if (owner == null || !owner.executionId().equals(intent.queryId())
                || claimedToken != owner.fencingToken()
                || owner.fencingToken() < intent.executionFencingToken()
                || owner.fencingToken() == intent.executionFencingToken() && !sameOwner(owner, intent)) {
            return WriteRecoveryOutcome.DEFERRED;
        }
        var catalog = current(descriptor, intent.tenantId());
        var declaration = catalog.sourceDeclaration();
        var authority = initialAuthority(declaration);
        var prepared = authority.original(intent);
        var control = new JdbcTableControlStore(data).findById(prepared.plan().controlTableId())
                .orElseThrow(() -> new IllegalStateException("Original Iceberg CREATE control is absent"));
        var actor = org.pangrova.security.authorization.deferred.DeferredPolicyReader.restorePrincipal(
                intent.principal(), intent.tenantId());
        var registration = initialRegistration(actor, control);
        try (var sdk = acquireFormat()) {
            JdbcIcebergInitialAuthority.SeedCheck check = (actual, frozen) -> unchecked(sdk, format -> {
                format.requireInitialSeed(actual, frozen);
                return null;
            });
            return completeInitial(owner, declaration, catalog, prepared, authority, registration, check, sdk);
        } catch (IOException failure) {
            throw new UncheckedIOException("Original Iceberg CREATE recovery remains unconfirmed", failure);
        }
    }

    private JdbcIcebergInitialAuthority initialAuthority(SourceCatalogDeclaration declaration) {
        return new JdbcIcebergInitialAuthority(data, declaration.deployment(), new JdbcExecutionTransactionFence(),
                models, CoordinatorTableWriteAuthority.create());
    }

    private JdbcIcebergInitialAuthority.Registration initialRegistration(
            UserIdentity actor, TableControlRecord control) {
        var tables = new JdbcTableControlStore(data);
        return new JdbcIcebergInitialAuthority.Registration() {
            @Override public void authorize(java.sql.Connection connection, WriteCommitEntry intent)
                    throws java.sql.SQLException {
                if (!actor.principal().equals(intent.principal())) {
                    throw new SecurityException("Original CREATE principal differs from its durable receipt");
                }
                var subject = JdbcRoleStore.read(connection, actor.principal(), actor.groups());
                var table = intent.authorizationReceipt().declaration().table();
                DynamicRbacAccessControl.requireTableGrant(actor, subject.grants(), table.catalog(),
                        table.schema(), table.table(), Privilege.CREATE_TABLE);
            }

            @Override public void reserve(java.sql.Connection connection, JdbcIcebergInitialAuthority.Prepared original)
                    throws java.sql.SQLException {
                tables.reserveOriginalCreate(connection, control, original.intent().queryId(),
                        original.intent().commitFingerprint(), original.intent().tenantId());
            }

            @Override public void activate(java.sql.Connection connection, JdbcIcebergInitialAuthority.Prepared original)
                    throws java.sql.SQLException {
                tables.activateOriginalCreate(connection, control, original.intent().queryId(),
                        original.intent().commitFingerprint(), original.intent().tenantId());
            }
        };
    }

    private WriteRecoveryOutcome completeInitial(ExecutionAnchor owner, SourceCatalogDeclaration declaration,
            CatalogDescriptor catalog, JdbcIcebergInitialAuthority.Prepared original,
            JdbcIcebergInitialAuthority authority,
            JdbcIcebergInitialAuthority.Registration registration, JdbcIcebergInitialAuthority.SeedCheck check,
            ConnectorServiceLease<IcebergOriginalSdkWriteFormat> sdk) throws IOException {
        var bound = authority.bind(owner, original, registration, check);
        var resolved = resolve(catalog, original.intent().tenantId());
        var host = ConnectorServiceLease.captureHostContext();
        var records = bound.recoverPage(null, 2);
        if (records.size() != 1) throw new IllegalStateException("Initial Iceberg needs its one original seed");
        var record = records.get(0);
        if (record.state() == CatalogWriteObjectState.STARTED) return WriteRecoveryOutcome.QUARANTINED;
        if (record.state() == CatalogWriteObjectState.RESERVED) {
            call(sdk, format -> format.writeInitialSeed(declaration, original.seed(),
                    new IcebergOriginalSlotPort(host, bound), resolved, deployment.drafts(), deployment.spoolLimit()));
        } else if (record.state() == CatalogWriteObjectState.ACKNOWLEDGED) {
            call(sdk, format -> {
                format.recoverAcknowledged(declaration, resolved,
                        new IcebergOriginalSlotPort(host, bound), record.slot());
                return null;
            });
        }
        var verified = bound.recoverPage(null, 2).get(0);
        if (verified.state() != CatalogWriteObjectState.VERIFIED) return WriteRecoveryOutcome.QUARANTINED;
        var exact = new CatalogObjectMembership.ExactReceipt(verified.slot().uri(),
                verified.original().orElseThrow(), verified.slot().sha256());
        call(sdk, format -> {
            format.verifyInitialSeed(declaration, original.seed(), exact, resolved);
            return null;
        });
        authority.finish(owner, original, exact, registration, check);
        return WriteRecoveryOutcome.COMMITTED;
    }


    @Override
    public void verifySelectedWriteReceipt(CatalogDescriptor descriptor, String tenant,
            ConnectorOutputTableHandle handle, TaskRequest original,
            org.pangrova.protocol.rest.data.WriteResultDescriptor result) {
        if (!qualifies(descriptor, tenant) || !handle.requiresOriginalSdkPublication() || original == null
                || original.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE
                || !handle.writeMode().equals(original.getExecutionOptions().getWrite().getWriteMode())
                || !tenant.equals(original.getSecurity().getTenantId())
                || !CatalogExecutionBindingFactory.from(descriptor).equals(original.getExecutionOptions().getWrite()
                        .getOutputBinding().getConnector().getCatalog())
                || result == null || !result.commitFragments().isEmpty()) {
            throw new IllegalArgumentException("Selected Iceberg write requires its exact original task");
        }
        var allocation = reopenTask(original).allocation();
        var table = handle.targetTable().orElseThrow();
        var identity = handle.tableIdentity().filter(value ->
                ConnectorFormat.ICEBERG.formatName().equals(value.format())).orElseThrow();
        if (!allocation.tableUuid().equals(UUID.fromString(identity.formatTableUuid()))
                || !allocation.scope().tableRoot().equals(identity.location())
                || !allocation.schema().equals(table.schema()) || !allocation.table().equals(table.table())
                || allocation.baseSnapshot() != handle.writeBaseSnapshotId().orElseThrow()) {
            throw new IllegalArgumentException("Selected Iceberg write differs from its original table or snapshot");
        }
        var operation = switch (handle.writeMode()) {
            case "INSERT" -> IcebergPublicationOperation.APPEND;
            case "OVERWRITE" -> IcebergPublicationOperation.WHOLE_TABLE_OVERWRITE;
            default -> throw new IllegalArgumentException("Unsupported original Iceberg write");
        };
        byte[] metadata = result.commitMetadata();
        if (metadata == null || metadata.length == 0) {
            throw new IllegalArgumentException("Missing selected Iceberg write receipt");
        }
        if (IcebergEmptyAppendReceipt.isEnvelope(metadata)) {
            if (operation != IcebergPublicationOperation.APPEND
                    || !java.util.Arrays.equals(metadata, IcebergEmptyAppendReceipt.issued(allocation).encode())) {
                throw new IllegalArgumentException("Empty Iceberg receipt differs from its original allocation");
            }
        } else {
            var receipt = IcebergWorkerWriteReceipt.decode(metadata);
            receipt.requireOperation(operation);
            receipt.requireAllocation(allocation);
        }
    }

    @Override
    public CommittedWrite commit(ExecutionAnchor owner, CatalogDescriptor descriptor,
            ConnectorOutputTableHandle handle, WriteCommitEntry intent) {
        if (!sameOwner(owner, intent)) {
            throw new IllegalArgumentException("Original Iceberg commit differs from its admitted execution owner");
        }
        return publish(owner, descriptor, handle, intent);
    }

    @Override
    public boolean supportsCdcRecovery(CatalogDescriptor descriptor, ConnectorOutputTableHandle handle,
            WriteCommitEntry intent) {
        if (!qualifies(descriptor, intent.tenantId()) || !canPublishCdc(descriptor.name(), intent.tenantId(), handle)
                || intent.copyFile() != null || intent.cdcSource() == null || intent.fragments().size() != 1
                || intent.cdcSource().ranges().size() != 1 || intent.cdcSource().physicalSource().isEmpty()) {
            return false;
        }
        var receipt = org.pangrova.protocol.catalog.IcebergCdcWorkerWriteReceipt.decode(intent.fragments().get(0));
        receipt.requireSource(intent.cdcSource(), intent.writeOutputBinding());
        receipt.requireOperation(intent.writeMode());
        return true;
    }

    @Override
    public WriteRecoveryOutcome recover(CatalogDescriptor descriptor, ConnectorOutputTableHandle handle,
            WriteCommitEntry intent, long claimedToken) {
        if (intent.cdcSource() != null && !supportsCdcRecovery(descriptor, handle, intent)) {
            return WriteRecoveryOutcome.QUARANTINED;
        }
        var owner = currentOwner.apply(intent.queryId()).orElse(null);
        if (owner == null || !owner.executionId().equals(intent.queryId())
                || claimedToken != owner.fencingToken()
                || owner.fencingToken() < intent.executionFencingToken()
                || owner.fencingToken() == intent.executionFencingToken() && !sameOwner(owner, intent)) {
            return WriteRecoveryOutcome.DEFERRED;
        }
        publish(owner, descriptor, handle, intent);
        return WriteRecoveryOutcome.COMMITTED;
    }

    private CommittedWrite publish(ExecutionAnchor owner, CatalogDescriptor descriptor,
            ConnectorOutputTableHandle handle, WriteCommitEntry intent) {
        var current = current(descriptor, intent.tenantId());
        boolean cdc = intent.cdcSource() != null;
        if (!handle.writeMode().equals(intent.writeMode()) || intent.copyFile() != null
                || cdc && !canPublishCdc(intent.catalogName(), intent.tenantId(), handle)
                || !current.name().equals(intent.catalogName())) {
            throw new IllegalArgumentException("Original Iceberg intent differs from its bound ordinary operation");
        }
        var selected = parent(current, intent.tenantId(), handle, OptionalLong.of(intent.baseSnapshotId()));
        var source = selected.parent();
        var identity = source.identity();
        var metadata = source.metadata();
        var target = handle.targetTable().orElseThrow();
        var plan = new CatalogWriteObjectReservation.Plan(intent.queryId(), intent.commitFingerprint(),
                selected.declaration().deployment(), intent.tenantId(), target.schema(), target.table(),
                selected.controlTableId(), identity.tableUuid(), identity.snapshot(), metadata.revision().provider(),
                new CatalogObjectMembership.Scope(metadata.revision().scopeSha256(), identity.tableRoot()));
        var original = IcebergOriginalWriteIntent.of(intent.catalogName(), intent.tableName(), intent.writeMode(),
                intent.commitContext(), intent.fragments());
        var resolved = resolve(current, intent.tenantId());
        var host = ConnectorServiceLease.captureHostContext();
        try (var sdk = acquireFormat()) {
            var authority = new JdbcWriteCommitObjectAuthority(data, selected.declaration().deployment(),
                    new JdbcWriteCommitObjectAuthority.Security(new JdbcExecutionTransactionFence(),
                            models, CoordinatorTableWriteAuthority.create(),
                            (entry, declaration, bound, uri) -> unchecked(sdk, format -> {
                                requireIntent(entry, original);
                                format.verifyPlan(original, declaration, bound, uri);
                                return null;
                            }),
                            (entry, declaration, bound, request, members) -> call(sdk, format -> {
                                requireIntent(entry, original);
                                return format.verifyPublication(
                                        original, declaration, bound, request, members, resolved);
                            })));
            if (!cdc && "INSERT".equals(intent.writeMode()) && emptyAppend(original)) {
                authority.commitEmptyIssuedIcebergAppend(owner, plan, identity.metadataUri(),
                        (entry, declaration, bound, uri) -> unchecked(sdk, format -> {
                            requireIntent(entry, original);
                            format.verifyEmptyAppend(original, declaration, bound);
                            return null;
                        }));
            } else if (cdc && emptyCdc(original)) {
                authority.commitEmptyIssuedIcebergCdc(owner, plan, identity.metadataUri(),
                        (entry, declaration, bound, uri) -> unchecked(sdk, format -> {
                            requireIntent(entry, original);
                            format.verifyEmptyCdc(original, declaration, bound);
                            return null;
                        }));
            } else {
                authority.writeIssuedIceberg(owner, plan, identity.metadataUri(),
                    (bound, slot) -> call(sdk, format -> {
                        format.recoverAcknowledged(selected.declaration(), resolved,
                                new IcebergOriginalSlotPort(host, bound), slot);
                        return null;
                    }),
                    (entry, declaration, bound, base, admitted) -> call(sdk, format -> {
                        requireIntent(entry, original);
                        return format.prepare(original, declaration, new IcebergOriginalSlotPort(host, bound),
                                base, admitted, resolved, deployment.drafts(), deployment.spoolLimit());
                    }));
            }
            // Only after the actual accepted CAS, count the same proved official SDK winners.
            return unchecked(sdk, format -> format.committedWrite(original));
        } catch (IOException failure) {
            throw new IllegalStateException("Original Iceberg durable publication is unconfirmed", failure);
        }
    }

    private static boolean emptyAppend(IcebergOriginalWriteIntent original) {
        var fragments = original.fragments();
        return !fragments.isEmpty() && fragments.stream().allMatch(
                org.pangrova.protocol.catalog.IcebergEmptyAppendReceipt::isEnvelope);
    }

    private static boolean emptyCdc(IcebergOriginalWriteIntent original) {
        if (original.fragments().size() != 1) {
            throw new IllegalArgumentException("Original Iceberg CDC requires one exact range");
        }
        return org.pangrova.protocol.catalog.IcebergCdcWorkerWriteReceipt.decode(
                original.fragments().get(0)).outputs().isEmpty();
    }

    private static void requireIntent(WriteCommitEntry entry, IcebergOriginalWriteIntent expected) {
        if (!entry.commitFingerprint().equals(expected.commitFingerprint())
                || !entry.queryId().equals(expected.queryId())
                || !entry.tenantId().equals(expected.tenantId()) || !entry.catalogName().equals(expected.catalogName())
                || !entry.tableName().equals(expected.tableName()) || !entry.principal().equals(expected.principal())
                || !entry.writeMode().equals(expected.writeMode())
                || entry.baseSnapshotId() != expected.baseSnapshotId()
                || !entry.authorizationReceipt().equals(expected.authorizationReceipt())
                || !Objects.equals(entry.cdcSource(), expected.cdcSource())
                || !Objects.equals(entry.copyFile(), expected.copyFile())
                || !java.util.Arrays.equals(entry.writeOutputBinding(), expected.writeOutputBinding())) {
            throw new IllegalStateException("Original Iceberg publication journal changed");
        }
    }

    private JdbcIcebergOriginalWriteReads.Prepared parent(CatalogDescriptor descriptor, String tenant,
            ConnectorOutputTableHandle handle, OptionalLong snapshot) {
        if (!handle.requiresOriginalSdkPublication()
                || !java.util.List.of("INSERT", "OVERWRITE").contains(handle.writeMode())) {
            throw new IllegalArgumentException("Expected typed original Iceberg output");
        }
        var table = handle.targetTable().orElseThrow();
        var identity = handle.tableIdentity().filter(value ->
                ConnectorFormat.ICEBERG.formatName().equals(value.format())).orElseThrow();
        var selected = reads.parent(descriptor.sourceDeclaration().deployment(),
                new SourceTableKey(tenant, table), snapshot);
        var observed = selected.parent().identity();
        if (!observed.tableUuid().equals(UUID.fromString(identity.formatTableUuid()))
                || !observed.tableRoot().equals(identity.location())
                || handle.writeBaseSnapshotId().orElseThrow() != observed.snapshot()) {
            throw new IllegalArgumentException("Original Iceberg output differs from its accepted immutable parent");
        }
        return selected;
    }

    private CatalogDescriptor current(CatalogDescriptor descriptor, String tenant) {
        var actual = catalogs.apply(descriptor.name()).orElseThrow();
        if (!qualifies(actual, tenant)
                || !CatalogExecutionBindingFactory.from(actual)
                        .equals(CatalogExecutionBindingFactory.from(descriptor))) {
            throw new IllegalStateException("No independent qualification for the original Iceberg deployment");
        }
        return actual;
    }

    private Map<String, String> resolve(CatalogDescriptor descriptor, String tenant) {
        var storage = plugins.sealForPublication(descriptor).storageContract();
        org.pangrova.protocol.catalog.CatalogStorageRoutingContract.validateRaw(storage, descriptor.properties());
        var properties = new java.util.HashMap<String, String>();
        descriptor.providerProperties().forEach((key, value) ->
                properties.put(key, org.pangrova.security.secret.resolution.SecretTemplates.resolve(
                        secrets, value, tenant)));
        org.pangrova.protocol.catalog.CatalogStorageRoutingContract.validateResolved(
                storage, descriptor.properties(), properties);
        return Map.copyOf(properties);
    }

    private <T> T unchecked(FormatCall<T> operation) {
        try (var sdk = acquireFormat()) {
            return unchecked(sdk, operation);
        }
    }

    private static <T> T unchecked(ConnectorServiceLease<IcebergOriginalSdkWriteFormat> sdk,
            FormatCall<T> operation) {
        try {
            return call(sdk, operation);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private ConnectorServiceLease<IcebergOriginalSdkWriteFormat> acquireFormat() {
        var lease = plugins.acquireService(ConnectorFormat.ICEBERG.connectorId(),
                IcebergOriginalSdkWriteFormat.class).orElseThrow(
                    () -> new IllegalStateException("No installed private original Iceberg SDK service"));
        try {
            if (lease.call(format -> format.getClass().getClassLoader()) == getClass().getClassLoader()) {
                throw new IllegalStateException("Original Iceberg requires its independent private plugin");
            }
            return lease;
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, lease);
            throw failure;
        }
    }

    private static <T> T call(ConnectorServiceLease<IcebergOriginalSdkWriteFormat> sdk,
            FormatCall<T> operation) throws IOException {
        try {
            return sdk.call(format -> {
                try {
                    return operation.apply(format);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            });
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    private static boolean sameOwner(ExecutionAnchor owner, WriteCommitEntry intent) {
        return owner.executionId().equals(intent.queryId()) && owner.ownerId().equals(intent.ownerId())
                && owner.ownerIncarnation().equals(intent.ownerIncarnation())
                && owner.fencingToken() == intent.executionFencingToken();
    }

    @FunctionalInterface
    private interface FormatCall<T> {
        T apply(IcebergOriginalSdkWriteFormat format) throws IOException;
    }
}
