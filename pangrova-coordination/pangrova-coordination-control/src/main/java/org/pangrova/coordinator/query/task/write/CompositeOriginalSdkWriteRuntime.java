package org.pangrova.coordinator.query.task.write;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.coordinator.enums.WriteRecoveryOutcome;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.authority.OriginalSdkWritePlan;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.query.dispatch.StatementExecutionContext;

import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;

/** Independent explicit SDK roles share the host transport, never a format grant or fallback. */
@Internal
public final class CompositeOriginalSdkWriteRuntime implements OriginalSdkWriteRuntime {
    private final List<OriginalSdkWriteRuntime> roles;

    public CompositeOriginalSdkWriteRuntime(List<OriginalSdkWriteRuntime> roles) {
        this.roles = List.copyOf(roles);
        if (this.roles.isEmpty()) throw new IllegalArgumentException("No original SDK roles");
    }

    private Optional<OriginalSdkWriteRuntime> matching(Predicate<OriginalSdkWriteRuntime> admitted) {
        var matched = roles.stream().filter(admitted).toList();
        if (matched.size() > 1) throw new IllegalStateException("Ambiguous qualified original SDK role");
        return matched.isEmpty() ? Optional.empty() : Optional.of(matched.get(0));
    }

    private OriginalSdkWriteRuntime write(CatalogDescriptor catalog, String tenant) {
        return matching(role -> role.qualifies(catalog, tenant)).orElseThrow(
                () -> new IllegalStateException("No independent qualified original SDK write role"));
    }

    @Override public boolean qualifies(CatalogDescriptor catalog, String tenant) {
        return matching(role -> role.qualifies(catalog, tenant)).isPresent();
    }

    @Override public Optional<ColumnAddition> columnAddition(CatalogDescriptor catalog, String tenant) {
        return matching(role -> role.qualifies(catalog, tenant))
                .flatMap(role -> role.columnAddition(catalog, tenant));
    }

    @Override public boolean supportsCreate(CatalogDescriptor catalog, String tenant) {
        return matching(role -> role.supportsCreate(catalog, tenant)).isPresent();
    }

    @Override public boolean supportsCreate(CatalogDescriptor catalog, String tenant,
            StatementExecutionContext context) {
        return matching(role -> role.supportsCreate(catalog, tenant, context)).isPresent();
    }

    @Override public boolean supportsCreateRecovery(CatalogDescriptor catalog, WriteCommitEntry intent) {
        return matching(role -> role.qualifies(catalog, intent.tenantId())
                && role.supportsCreateRecovery(catalog, intent)).isPresent();
    }

    @Override public WriteRecoveryOutcome recoverCreate(CatalogDescriptor catalog, WriteCommitEntry intent,
            long claimedToken) {
        return matching(role -> role.qualifies(catalog, intent.tenantId())
                && role.supportsCreateRecovery(catalog, intent))
                .map(role -> role.recoverCreate(catalog, intent, claimedToken))
                .orElse(WriteRecoveryOutcome.QUARANTINED);
    }

    @Override public OriginalSdkWritePlan prepare(ExecutionAnchor owner, String tenant, CatalogDescriptor catalog,
            ConnectorOutputTableHandle handle, WriteOutputBinding output) {
        return write(catalog, tenant).prepare(owner, tenant, catalog, handle, output);
    }

    @Override public void verifySelectedWriteReceipt(CatalogDescriptor catalog, String tenant,
            ConnectorOutputTableHandle handle, org.pangrova.protocol.v2.TaskRequest original,
            org.pangrova.protocol.rest.data.WriteResultDescriptor result) {
        write(catalog, tenant).verifySelectedWriteReceipt(catalog, tenant, handle, original, result);
    }

    @Override public CommittedWrite commit(ExecutionAnchor owner, CatalogDescriptor catalog,
            ConnectorOutputTableHandle handle, WriteCommitEntry intent) {
        return write(catalog, intent.tenantId()).commit(owner, catalog, handle, intent);
    }

    @Override public boolean supportsCdcRecovery(CatalogDescriptor catalog, ConnectorOutputTableHandle handle,
            WriteCommitEntry intent) {
        return matching(role -> role.qualifies(catalog, intent.tenantId())
                && role.supportsCdcRecovery(catalog, handle, intent)).isPresent();
    }

    @Override public WriteRecoveryOutcome recover(CatalogDescriptor catalog, ConnectorOutputTableHandle handle,
            WriteCommitEntry intent, long claimedToken) {
        var role = intent.cdcSource() == null ? write(catalog, intent.tenantId())
                : matching(value -> value.qualifies(catalog, intent.tenantId())
                        && value.supportsCdcRecovery(catalog, handle, intent)).orElseThrow(
                                () -> new IllegalStateException("No independently qualified original CDC role"));
        return role.recover(catalog, handle, intent, claimedToken);
    }

    @Override public void create(CatalogDescriptor catalog, StatementExecutionContext context) {
        matching(role -> role.supportsCreate(catalog, context.session().tenantId(), context)).orElseThrow(
                () -> new IllegalStateException("No independent qualified original SDK CREATE role"))
                .create(catalog, context);
    }
}
