package org.pangrova.query.api.write;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;

import java.util.Objects;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.authorization.SynchronousGeneratedWrite;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;

/** Authenticated write intent; contains no source rows or bearer credentials. */
@Internal
public record WriteAuthorityRequest(
        QualifiedTableName table, ConnectorSession session, String writeMode,
        List<TablePermission> observedReadPermissions, Set<Privilege> requiredWritePrivileges,
        WriteDeclarationSnapshot compiledDeclaration, boolean internalMaterializationExecution,
        Optional<SynchronousGeneratedWrite.Plan> synchronousWritePlan, Optional<String> retainedMediaColumn,
        Optional<QualifiedTableName> retainedFileSource) {
    public WriteAuthorityRequest(QualifiedTableName table, ConnectorSession session, String writeMode,
            List<TablePermission> observedReadPermissions, Set<Privilege> requiredWritePrivileges,
            WriteDeclarationSnapshot compiledDeclaration, boolean internalMaterializationExecution,
            Optional<SynchronousGeneratedWrite.Plan> synchronousWritePlan, Optional<String> retainedMediaColumn) {
        this(table, session, writeMode, observedReadPermissions, requiredWritePrivileges, compiledDeclaration,
                internalMaterializationExecution, synchronousWritePlan, retainedMediaColumn, Optional.empty());
    }

    public WriteAuthorityRequest(QualifiedTableName table, ConnectorSession session, String writeMode,
            List<TablePermission> observedReadPermissions, Set<Privilege> requiredWritePrivileges,
            WriteDeclarationSnapshot compiledDeclaration, boolean internalMaterializationExecution,
            Optional<SynchronousGeneratedWrite.Plan> synchronousWritePlan) {
        this(table, session, writeMode, observedReadPermissions, requiredWritePrivileges, compiledDeclaration,
                internalMaterializationExecution, synchronousWritePlan, Optional.empty());
    }

    public WriteAuthorityRequest(QualifiedTableName table, ConnectorSession session, String writeMode,
            List<TablePermission> observedReadPermissions, Set<Privilege> requiredWritePrivileges,
            WriteDeclarationSnapshot compiledDeclaration, boolean internalMaterializationExecution) {
        this(table, session, writeMode, observedReadPermissions, requiredWritePrivileges, compiledDeclaration,
                internalMaterializationExecution, Optional.empty());
    }

    public WriteAuthorityRequest {
        Objects.requireNonNull(table, "table");
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(writeMode, "writeMode");
        Objects.requireNonNull(compiledDeclaration, "compiledDeclaration");
        if (!compiledDeclaration.table().equals(table)) {
            throw new IllegalArgumentException("Compiled write declaration must identify the requested table");
        }
        synchronousWritePlan = Objects.requireNonNull(synchronousWritePlan, "synchronousWritePlan");
        if (synchronousWritePlan.isPresent() && (internalMaterializationExecution
                || !"INSERT".equals(writeMode) || !compiledDeclaration.hasGeneratedColumns())) {
            throw new IllegalArgumentException("Synchronous generated write belongs to its ordinary INSERT only");
        }
        observedReadPermissions = List.copyOf(observedReadPermissions);
        requiredWritePrivileges = Set.copyOf(requiredWritePrivileges);
        if (writeMode.isBlank() || session.getUser() == null || session.getUser().isBlank()) {
            throw new IllegalArgumentException(
                    "Write authority requires a real principal and write mode");
        }
        if (requiredWritePrivileges.isEmpty() || !Set.of(Privilege.INSERT, Privilege.UPDATE, Privilege.DELETE)
                .containsAll(requiredWritePrivileges)) {
            throw new IllegalArgumentException("Original write actions must be explicit");
        }
        if (observedReadPermissions.stream().anyMatch(permission -> permission.privilege() != Privilege.SELECT
                || permission.readMode() != AuthorizedReadMode.SECURITY_TRANSFORMED)) {
            throw new IllegalArgumentException("Write reads require actual protected compilation observations");
        }
        Objects.requireNonNull(retainedMediaColumn);
        if (retainedFileSource.isPresent()
                && (retainedFileSource.orElseThrow().equals(table) || retainedMediaColumn.isEmpty())) {
            throw new IllegalArgumentException("Retained FILE requires one separate selected source");
        }
        if (retainedMediaColumn.isPresent()) {
            if (internalMaterializationExecution || compiledDeclaration.hasGeneratedColumns()
                    || !"INSERT".equals(writeMode) || !requiredWritePrivileges.equals(Set.of(Privilege.INSERT))
                    || observedReadPermissions.size() != 1) {
                throw new IllegalArgumentException("Retained media requires its single original INSERT read");
            }
            var read = observedReadPermissions.get(0);
            if (!read.table().equals(retainedFileSource.orElse(table))
                    || !read.columns().equals(Set.of(retainedMediaColumn.orElseThrow()))
                    || read.observedPolicy().rowFilter().isPresent()
                    || read.observedPolicy().columnMasks().values().stream().anyMatch(Optional::isPresent)) {
                throw new IllegalArgumentException("Retained media requires its exact untransformed column");
            }
        }
    }

    /** The transaction rechecks RAW_READ before admitting a physical retained-cell read. */
    public List<TablePermission> readsForAuthorization() {
        if (retainedMediaColumn.isEmpty()) return observedReadPermissions;
        return List.of(new TablePermission(retainedFileSource.orElse(table),
                Set.of(retainedMediaColumn.orElseThrow()), Privilege.SELECT,
                AuthorizedReadMode.RAW_READ,
                org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot.empty()));
    }
}
