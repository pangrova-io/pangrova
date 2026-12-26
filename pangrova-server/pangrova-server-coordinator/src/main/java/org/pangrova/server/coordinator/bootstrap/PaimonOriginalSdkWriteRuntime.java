package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.coordinator.enums.WriteRecoveryOutcome;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.authority.OriginalSdkWritePlan;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt;
import org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;
import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.query.dispatch.StatementExecutionContext;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.UUID;

/** Format-specific host integration; never imports the private format SDK or owns new catalog state. */
final class PaimonOriginalSdkWriteRuntime implements OriginalSdkWriteRuntime {
    private final PaimonOriginalSdkWriteDeployment deployment;
    private final PaimonAuthoritativeCatalogFactory catalogs;
    private final Function<String, Optional<ExecutionAnchor>> currentOwner;
    private final org.pangrova.protocol.catalog.PaimonTaskReadAccess reads;

    PaimonOriginalSdkWriteRuntime(PaimonOriginalSdkWriteDeployment deployment,
            PaimonAuthoritativeCatalogFactory catalogs, Function<String, Optional<ExecutionAnchor>> currentOwner,
            org.pangrova.protocol.catalog.PaimonTaskReadAccess reads) {
        this.deployment = Objects.requireNonNull(deployment);
        this.catalogs = Objects.requireNonNull(catalogs);
        this.currentOwner = Objects.requireNonNull(currentOwner);
        this.reads = Objects.requireNonNull(reads);
    }

    @Override public boolean qualifies(CatalogDescriptor catalog, String tenant) {
        return tenant != null && !tenant.isBlank() && ConnectorFormat.PAIMON.connectorId().equals(catalog.provider())
                && catalog.state() == CatalogState.ACTIVE && catalog.deploymentUse() == CatalogDeploymentUse.SERVING
                && "pangrova".equals(catalog.properties().get("metastore"))
                && (catalog.allowedTenants().isEmpty() || catalog.allowedTenants().contains(tenant))
                && deployment.qualification().test(CatalogExecutionBindingFactory.from(catalog), tenant);
    }

    @Override public java.util.Optional<ColumnAddition> columnAddition(CatalogDescriptor descriptor, String tenant) {
        if (!qualifies(descriptor, tenant)) return java.util.Optional.empty();
        return java.util.Optional.of((context, identity) ->
                catalog(descriptor, tenant).prepareColumnAddition(context, identity));
    }

    @Override public OriginalSdkWritePlan prepare(ExecutionAnchor owner, String tenant, CatalogDescriptor descriptor,
            ConnectorOutputTableHandle handle, WriteOutputBinding output) {
        var catalog = catalog(descriptor, tenant);
        var planned = catalog.bindAppend(tenant, table(handle), output);
        return catalog.dispatchPlan(owner, planned);
    }

    boolean owns(PaimonOriginalSdkWriteDeployment role) { return deployment == role; }

    org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange readExchange(
            java.util.function.Function<String, org.pangrova.protocol.rest.task.SubmitTaskRequest> tasks,
            java.util.function.Function<String, String> workers) {
        return new org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange(
                tasks, workers, this::reopenTask, reads);
    }

    OriginalSdkWriteAdmission.PaimonAppend reopenTask(
            org.pangrova.protocol.v2.TaskRequest task) {
        var output = task.getExecutionOptions().getWrite().getOutputBinding();
        var binding = output.getConnector().getCatalog();
        String tenant = task.getSecurity().getTenantId();
        if (!output.hasConnector() || tenant.isBlank() || !ConnectorFormat.PAIMON.connectorId()
                .equals(binding.getConnectorProvider())
                || !deployment.qualification().test(binding, tenant)) {
            throw new IllegalArgumentException("Original Paimon task lacks its explicit read role");
        }
        return catalogs.reopenWorkerAdmission(task);
    }

    @Override public void create(CatalogDescriptor descriptor, StatementExecutionContext context) {
        catalog(descriptor, context.session().tenantId()).create(context);
    }

    @Override public void verifySelectedWriteReceipt(CatalogDescriptor descriptor, String tenant,
            ConnectorOutputTableHandle handle, org.pangrova.protocol.v2.TaskRequest original,
            org.pangrova.protocol.rest.data.WriteResultDescriptor result) {
        if (!qualifies(descriptor, tenant) || !handle.requiresOriginalSdkPublication() || original == null
                || original.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE
                || !handle.writeMode().equals(original.getExecutionOptions().getWrite().getWriteMode())
                || !tenant.equals(original.getSecurity().getTenantId())
                || !CatalogExecutionBindingFactory.from(descriptor).equals(original.getExecutionOptions().getWrite()
                        .getOutputBinding().getConnector().getCatalog())
                || result == null || !result.commitFragments().isEmpty()) {
            throw new IllegalArgumentException("Selected Paimon write requires its exact original task");
        }
        var admission = reopenTask(original);
        if (!table(handle).equals(admission.selection().root().tableUuid())) {
            throw new IllegalArgumentException("Selected Paimon write targets a different table");
        }
        // Reconstruct the slots from the dispatched request, never from the returned receipt.
        byte[] metadata = result.commitMetadata();
        if (metadata == null || metadata.length == 0) {
            throw new IllegalArgumentException("Missing selected Paimon write receipt");
        }
        if (PaimonEmptyAppendReceipt.isEnvelope(metadata)) {
            var expected = admission instanceof OriginalSdkWriteAdmission.PaimonFixed fixed
                    ? PaimonEmptyAppendReceipt.issued(fixed.allocation())
                    : PaimonEmptyAppendReceipt.issued(admission.original());
            if (!java.util.Arrays.equals(metadata, expected.encode())) {
                throw new IllegalArgumentException("Empty Paimon receipt differs from its original allocation");
            }
        } else if (admission instanceof OriginalSdkWriteAdmission.PaimonFixed fixed) {
            PaimonFixedWorkerWriteReceipt.decode(metadata).requireAllocation(fixed.allocation());
        } else {
            PaimonWorkerWriteReceipt.decode(metadata).requireAllocation(admission.original());
        }
    }

    @Override public CommittedWrite commit(ExecutionAnchor owner, CatalogDescriptor descriptor,
            ConnectorOutputTableHandle handle, WriteCommitEntry intent) {
        if (!sameOwner(owner, intent)) {
            throw new IllegalStateException("Original Paimon publication differs from its admitted write owner");
        }
        requireOrdinaryIntent(descriptor, handle, intent);
        try {
            var catalog = catalog(descriptor, intent.tenantId());
            if ("INSERT".equals(intent.writeMode()) && hasEmptyAppend(intent)) {
                catalog.finishEmptyAppend(owner, table(handle));
                return new CommittedWrite(0L, 0L);
            }
            if (!"INSERT".equals(intent.writeMode()) && hasEmptyMutation(intent)) {
                catalog.finishEmptyMutation(owner, table(handle));
                return new CommittedWrite(0L, 0L);
            }
            catalog.appendIssued(owner, table(handle), deployment.drafts());
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IllegalStateException("Original Paimon SDK publication is unconfirmed", failure);
        }
        return committedEvidence(intent);
    }

    @Override public WriteRecoveryOutcome recover(CatalogDescriptor descriptor, ConnectorOutputTableHandle handle,
            WriteCommitEntry intent, long claimedToken) {
        var owner = currentOwner.apply(intent.queryId()).orElse(null);
        if (owner == null || !owner.executionId().equals(intent.queryId())
                || claimedToken != owner.fencingToken()
                || owner.fencingToken() < intent.executionFencingToken()) {
            return WriteRecoveryOutcome.DEFERRED;
        }
        if (!sameOwner(owner, intent)) {
            if (owner.fencingToken() == intent.executionFencingToken() || intent.executionFencingToken() <= 0) {
                return WriteRecoveryOutcome.DEFERRED;
            }
            requireOrdinaryIntent(descriptor, handle, intent);
            if (!"INSERT".equals(intent.writeMode()) && hasEmptyMutation(intent)) {
                return WriteRecoveryOutcome.DEFERRED;
            }
            var catalog = catalog(descriptor, intent.tenantId());
            var table = table(handle);
            if ("INSERT".equals(intent.writeMode()) && hasEmptyAppend(intent)) {
                catalog.finishEmptyAppend(owner, table);
            } else if (!catalog.replaySealed(owner, table, intent.commitFingerprint())) {
                // A successor cannot create a prepare, stage new objects or rerun the original worker.
                return WriteRecoveryOutcome.DEFERRED;
            }
        } else {
            commit(owner, descriptor, handle, intent);
        }
        return WriteRecoveryOutcome.COMMITTED;
    }

    private static void requireOrdinaryIntent(CatalogDescriptor descriptor, ConnectorOutputTableHandle handle,
            WriteCommitEntry intent) {
        if (!handle.writeMode().equals(intent.writeMode())
                || !java.util.List.of("INSERT", "DELETE", "MERGE").contains(intent.writeMode())
                || intent.copyFile() != null || intent.cdcSource() != null
                || !descriptor.name().equals(intent.catalogName())) {
            throw new IllegalStateException("Original Paimon publication differs from its admitted write intent");
        }
    }

    private PaimonAuthoritativeCatalogFactory.Catalog catalog(CatalogDescriptor descriptor, String tenant) {
        if (!qualifies(descriptor, tenant)) {
            throw new IllegalStateException("Original Paimon SDK deployment is no longer qualified");
        }
        return catalogs.open(new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                descriptor.revision()));
    }

    private static UUID table(ConnectorOutputTableHandle handle) {
        if (!handle.requiresOriginalSdkPublication()
                || !java.util.List.of("INSERT", "DELETE", "MERGE").contains(handle.writeMode())) {
            throw new IllegalArgumentException("Expected the exact original SDK write handle");
        }
        var identity = handle.tableIdentity().filter(value ->
                ConnectorFormat.PAIMON.formatName().equals(value.format())).orElseThrow();
        return UUID.fromString(identity.formatTableUuid());
    }

    private static boolean sameOwner(ExecutionAnchor owner, WriteCommitEntry intent) {
        return owner.executionId().equals(intent.queryId()) && owner.ownerId().equals(intent.ownerId())
                && owner.ownerIncarnation().equals(intent.ownerIncarnation())
                && owner.fencingToken() == intent.executionFencingToken();
    }

    private static boolean hasEmptyAppend(WriteCommitEntry intent) {
        var fragments = intent.fragments();
        return !fragments.isEmpty() && fragments.stream().allMatch(
                PaimonEmptyAppendReceipt::isEnvelope);
    }

    private static boolean hasEmptyMutation(WriteCommitEntry intent) {
        return intent.fragments().size() == 1 && PaimonFixedWorkerWriteReceipt.isEnvelope(intent.fragments().get(0))
                && PaimonFixedWorkerWriteReceipt.decode(intent.fragments().get(0)).emptyMutation();
    }

    private static CommittedWrite committedEvidence(WriteCommitEntry intent) {
        // Only the exclusive primary-key receipt contains independently reopened physical row evidence.
        // Neither input row count nor new-group logical count proves the number of changed table keys.
        if (intent.fragments().size() != 1) return CommittedWrite.unproven();
        byte[] wire = intent.fragments().get(0);
        if (!PaimonFixedWorkerWriteReceipt.isEnvelope(wire)) return CommittedWrite.unproven();
        var receipt = PaimonFixedWorkerWriteReceipt.decode(wire);
        if (receipt.mode() == PaimonFixedWriteMode.APPEND) return CommittedWrite.unproven();
        long physical = receipt.results().stream().mapToLong(bucket -> bucket.primaryKeyEffect().physicalRows())
                .reduce(0L, Math::addExact);
        Long affected = receipt.mode() == PaimonFixedWriteMode.PRIMARY_KEY_DELETE
                ? receipt.results().stream().mapToLong(bucket -> bucket.primaryKeyEffect().logicalRows())
                        .reduce(0L, Math::addExact) : null;
        return new CommittedWrite(physical, affected);
    }
}
