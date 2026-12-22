package org.pangrova.coordinator.query.execution;

import org.pangrova.connector.api.enums.MergeMutationMode;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.dml.MergeStatement;
import org.pangrova.parser.api.ast.statement.dml.UpdateStatement;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.Optional;
import java.util.Set;

/** Keeps the original protected scan, action privileges and allocated base in one admission. */
final class StableRowUpdateAdmission {
    private final NativeWriteOperation operation;
    private final ConnectorReadSelection selection;
    private final AcceptedSourceSnapshot base;

    private StableRowUpdateAdmission(NativeWriteOperation operation, ConnectorReadSelection selection,
            AcceptedSourceSnapshot base) {
        this.operation = operation;
        this.selection = selection;
        this.base = base;
    }

    static void requireStatement(DmlWriteContext write, Statement statement) {
        var actions = write.policyObservation().orElseThrow().writePrivileges();
        boolean valid = statement instanceof UpdateStatement && write.writeMode().equals("UPDATE")
                && actions.equals(Set.of(Privilege.UPDATE))
                || statement instanceof MergeStatement && write.writeMode().equals("MERGE")
                && actions.contains(Privilege.UPDATE) && !actions.contains(Privilege.DELETE);
        if (!valid || !WritePolicyObservation.actions(statement).equals(actions)
                || !write.partitionSpec().isEmpty() || write.realtimeCreate().isPresent()
                || write.mergeMutationMode() != MergeMutationMode.COPY_ON_WRITE) {
            throw new AccessDeniedException("Stable row update requires its original protected SQL actions");
        }
    }

    static StableRowUpdateAdmission bind(PlannedQuery plan, DmlWriteContext write,
            ConnectorTableHandle current, String tenant, ConnectorMetadata metadata, ConnectorSession session) {
        plan.requireCurrentStableRowUpdateTarget(current);
        var target = plan.dmlWriteTarget().orElseThrow();
        var observation = write.policyObservation().orElseThrow();
        var name = write.targetTable();
        if (!target.operation().name().equals(write.writeMode())
                || !target.declaration().orElseThrow().equals(observation.declaration())
                || !observation.declaration().table().equals(name) || observation.declaration().hasGeneratedColumns()
                || observation.synchronousInsert().isPresent() || current.sqlOriginalInputLimits().isPresent()) {
            throw new AccessDeniedException("Stable row update target differs from its original declaration");
        }
        var selected = protectedTarget(plan, observation, current);
        var base = metadata.retainedPublication(session, selected).orElseThrow(() ->
                new IllegalStateException("Stable row update lacks its accepted publication"));
        if (!base.tenant().equals(tenant) || !base.deployment().catalog().equals(name.catalog())
                || base.version() != selected.snapshotId().orElseThrow()) {
            throw new AccessDeniedException("Stable row update publication differs from its selected version");
        }
        return new StableRowUpdateAdmission(NativeWriteOperation.valueOf(write.writeMode()), selected, base);
    }

    private static ConnectorReadSelection protectedTarget(PlannedQuery plan, WritePolicyObservation observation,
            ConnectorTableHandle current) {
        var name = observation.declaration().table();
        var sources = plan.splitSources();
        // Matched updates and the anti-join for inserts may enumerate a source separately.
        for (var scan : sources) {
            var binding = scan.readBinding().orElseThrow(() ->
                    new IllegalStateException("Stable row update lacks an immutable input binding"));
            if (binding.state() == ReadSnapshotState.UNVERSIONED
                    || binding.declaration().declarationEvidence() != TableDeclarationEvidence.EXACT) {
                throw new IllegalStateException("Stable row update requires an exact version of every input");
            }
        }
        var logical = plan.physicalToLogicalDynamicTables();
        var declaredReads = sources.stream().map(scan -> scan.relationAuthority().display())
                .map(table -> logical.getOrDefault(table, table)).collect(java.util.stream.Collectors.toSet());
        var protectedReads = observation.reads().stream().map(read -> read.table())
                .collect(java.util.stream.Collectors.toSet());
        if (!declaredReads.equals(protectedReads)) {
            throw new AccessDeniedException("Stable row update source permissions differ from its compiled scans");
        }
        var selections = sources.stream().filter(scan -> scan.relationAuthority().base().equals(name))
                .map(scan -> scan.readBinding().orElseThrow()).toList();
        if (selections.size() != 1 || !current.equals(selections.get(0).handle())) {
            throw new AccessDeniedException("Stable row update requires one exact protected target read");
        }
        var selected = selections.get(0);
        var columns = Set.copyOf(selected.declaration().metadata().columns());
        if (observation.reads().stream().noneMatch(read -> read.table().equals(name)
                && read.privilege() == Privilege.SELECT && read.readMode() == AuthorizedReadMode.SECURITY_TRANSFORMED
                && read.columns().equals(columns) && read.observedPolicy().columnMasks().keySet().equals(columns))) {
            throw new AccessDeniedException("Stable row update requires complete protected read permissions");
        }
        return selected;
    }

    ConnectorOutputTableHandle begin(ConnectorMetadata metadata, ConnectorSession session) {
        return switch (operation) {
            case UPDATE -> metadata.beginUpdate(session, selection.handle());
            case MERGE -> metadata.beginMerge(session, selection.handle());
            default -> throw new IllegalStateException("Unsupported stable row update operation");
        };
    }

    static void requireAllocation(Optional<StableRowUpdateAdmission> admission, ConnectorOutputTableHandle output) {
        if (admission.isPresent()) {
            admission.orElseThrow().requireAllocation(output);
        } else if (output.nativeWriteAllocation().filter(value -> value.operation().updatesStableRows()).isPresent()) {
            throw new AccessDeniedException("Stable row output requires its protected update admission");
        }
    }

    void requireAllocation(ConnectorOutputTableHandle output) {
        var revision = output.nativeDatasetFileBaseRevision().orElseThrow(() ->
                new IllegalStateException("Stable row update output lacks its exact base manifest revision"));
        var allocation = output.nativeWriteAllocation().orElseThrow();
        if (!revision.scopeSha256().equals(base.exactRevisionScopeSha256())
                || revision.sizeBytes() != base.manifestSize()
                || !operation.name().equals(output.writeMode()) || output.requiresOriginalSdkPublication()
                || output.nativeDatasetFileLimits().isEmpty()
                || allocation.operation() != operation || allocation.readVersion() != base.version()
                || !allocation.writeColumnNames().equals(selection.declaration().metadata().columns())
                || !output.writeBaseSnapshotId().equals(selection.snapshotId())
                || !output.targetTable().orElseThrow().equals(selection.declaration().metadata().table())
                || !output.tableIdentity().orElseThrow().equals(selection.handle().tableIdentity().orElseThrow())
                || !samePublication(output)) {
            throw new IllegalStateException("Stable row update output differs from its protected source");
        }
    }

    private boolean samePublication(ConnectorOutputTableHandle output) {
        var actual = output.acceptedWriteBaseSnapshot().orElseThrow(() ->
                new IllegalStateException("Stable row update output lacks its accepted base"));
        return base.deployment().equals(actual.deployment()) && base.generation() == actual.generation()
                && base.acceptedOriginRevision() == actual.acceptedOriginRevision()
                && base.manifestSize() == actual.manifestSize() && base.namingScheme().equals(actual.namingScheme())
                && SourceSnapshotCodec.publication(base).equals(SourceSnapshotCodec.publication(actual));
    }
}
