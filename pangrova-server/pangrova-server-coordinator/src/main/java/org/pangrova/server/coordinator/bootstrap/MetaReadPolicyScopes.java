package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.security.api.authorization.TableReadPolicySource.MetadataScope;
import org.pangrova.security.api.authorization.TableReadPolicySource.Target;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** Exact metadata-only relations. Never resolve a missing scope by table name. */
final class MetaReadPolicyScopes {
    private MetaReadPolicyScopes() {}

    @FunctionalInterface
    interface ScopedPolicyReader {
        MetaTableReadAuthorization.Policy select(String principal, QualifiedTableName name,
                CoordinatorMetaCatalogAuthority.Access access);
    }

    static Map<QualifiedTableName, ScopedPolicyReader> bind(Set<Target> targets, MetaIcebergPlanningRead declarations) {
        Map<QualifiedTableName, ScopedPolicyReader> scopes = new HashMap<>();
        for (var target : targets) {
            var key = new QualifiedTableName(target.catalog(), target.schema(), target.table());
            var scope = target.metadataScope().orElseThrow(MetaReadPolicyScopes::denied);
            if (!ConnectorFormat.ICEBERG.formatName().equals(scope.physical().format())
                    || !scope.physical().hasFormatUuid() || scope.physical().location().isBlank()
                    || scope.physical().schemaFingerprint().isBlank() || scopes.containsKey(key)) {
                throw denied();
            }
            scopes.put(key, (principal, name, access) -> {
                if (!key.equals(name)) throw denied();
                return select(declarations, scope, principal, name, access);
            });
        }
        return Map.copyOf(scopes);
    }

    private static MetaTableReadAuthorization.Policy select(MetaIcebergPlanningRead declarations,
            MetadataScope scope, String principal, QualifiedTableName name,
            CoordinatorMetaCatalogAuthority.Access access) {
        var deployment = scope.deployment();
        var catalog = access.catalog(name.catalog()).orElseThrow(MetaReadPolicyScopes::denied);
        if (!scope.tenant().equals(access.tenant()) || !deployment.incarnation().equals(catalog.incarnationId())
                || deployment.revision() != catalog.revision() || !access.canAccessSchema(name.catalog(), name.schema())
                || !access.canSelectTable(name.catalog(), name.schema(), name.table())) {
            throw denied();
        }
        var target = new IcebergInputReader.Target(access.tenant(), principal, access.revision(),
                name.catalog(), deployment.incarnation(), deployment.revision(), name.schema(), name.table());
        var result = access.runtime().managedIcebergCatalogAuthority().inputs().read(target,
                Optional.of(UUID.fromString(scope.physical().formatTableUuid())), Optional.empty(), Optional.empty(),
                access.deadline(), access.workflow());
        if (!(result instanceof IcebergInputReader.Input input)
                || !scope.physical().location().equals(input.table().location())) {
            throw denied();
        }
        var declared = declarations.declaration(name, catalog, access, input);
        var read = new SelectedTableRead(access.tenant(), principal, access.revision(), deployment, name,
                declared.selection().schemaIdentity().orElseThrow(MetaReadPolicyScopes::denied).tableIdentity(),
                input.snapshot().headRevision(), input.snapshot().snapshotId(), input.snapshot().headSha256(),
                declared.original().receipt());
        access.requireLive();
        return requireExact(scope, read, input);
    }

    static MetaTableReadAuthorization.Policy requireExact(MetadataScope scope, SelectedTableRead read,
            IcebergInputReader.Input input) {
        if (!scope.tenant().equals(read.tenant()) || !scope.deployment().equals(read.deployment())
                || !scope.physical().equals(read.identity())) throw denied();
        return MetaTableReadAuthorization.Policy.require(read, input);
    }

    private static AuthorizationDeniedException denied() {
        return new AuthorizationDeniedException("An exact current metadata policy scope is required");
    }
}
