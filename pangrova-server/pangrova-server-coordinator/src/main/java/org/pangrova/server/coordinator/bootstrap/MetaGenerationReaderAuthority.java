package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Each generated ANN window requires the reader's own grant and the current untransformed input. */
final class MetaGenerationReaderAuthority {
    private final CoordinatorMetaCatalogAuthority catalogs;

    MetaGenerationReaderAuthority(CoordinatorMetaRuntime runtime) {
        catalogs = new CoordinatorMetaCatalogAuthority(runtime);
    }

    void requireCurrent(String reader, GenerationManifest index, GenerationDispatchSpec build,
            GenerationDispatchSpec producer) {
        var original = producer.authorizationScope();
        var select = original.permissions().stream().filter(p -> p.privilege() == Privilege.SELECT).toList();
        if (!index.tenantId().equals(build.tenantId()) || !index.tenantId().equals(producer.tenantId())
                || select.size() != 1) {
            throw denied();
        }
        var read = select.get(0);
        var access = requireReader(index.tenantId(), reader, original, read);
        var table = read.table();
        var catalog = access.catalog(table.catalog()).orElseThrow(MetaGenerationReaderAuthority::denied);
        var target = new IcebergInputReader.Target(index.tenantId(), reader, access.revision(), table.catalog(),
                catalog.incarnationId(), catalog.revision(), table.schema(), table.table());
        var current = access.runtime().managedIcebergCatalogAuthority().inputs().read(target, Optional.empty(),
                Optional.empty(), Optional.empty(), access.deadline(), access.workflow());
        if (!(current instanceof IcebergInputReader.Input input) || input.rowFilter().isPresent()
                || !Long.toString(input.snapshot().snapshotId()).equals(index.sourceSnapshot())) {
            throw denied();
        }
        var columns = input.columns().stream().collect(Collectors.toUnmodifiableMap(
                IcebergInputReader.Column::name, Function.identity()));
        for (String selected : read.columns()) {
            var column = columns.get(selected);
            if (column == null || !column.readable() || column.requiresMask()) throw denied();
        }
        access.requireLive();
    }

    CoordinatorMetaCatalogAuthority.Access requireReader(String tenant, String principal,
            DeferredAuthorizationScope producer, TablePermission read) {
        var snapshot = producer.definitionSnapshot().orElseThrow(MetaGenerationReaderAuthority::denied);
        var table = snapshot.declaration().table();
        if (!table.equals(read.table()) || !producer.permissions().contains(read)) {
            throw new SecurityException("Generated ANN reader must use the exact original source permission");
        }
        if (!snapshot.declaration().hasGeneratedColumns() || read.privilege() != Privilege.SELECT
                || read.readMode() != AuthorizedReadMode.RAW_READ || read.columns().isEmpty()) {
            throw denied();
        }
        final CoordinatorMetaCatalogAuthority.Access access;
        try {
            access = catalogs.read(tenant, principal);
        } catch (AccessDeniedException unavailable) {
            throw denied();
        }
        if (!tenant.equals(access.tenant()) || !access.canSelectTable(table.catalog(), table.schema(), table.table())) {
            throw denied();
        }
        access.requireLive();
        return access;
    }

    private static AuthorizationDeniedException denied() {
        return new AuthorizationDeniedException("Generated ANN requires current raw source SELECT for this reader");
    }
}
