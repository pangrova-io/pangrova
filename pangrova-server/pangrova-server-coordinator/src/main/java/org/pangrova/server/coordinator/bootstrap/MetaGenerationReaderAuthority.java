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
        var models = build.stageGraph().modelSnapshots();
        var dependency = index.dependencySet().nativeGeneratedVectorIdentity(index.sourceId(), index.sourceSnapshot())
                .orElseThrow(MetaGenerationReaderAuthority::denied).publication();
        MetaGenerationJobs.requireGeneratedModels(index.sourceId(), original, producer.stageGraph().modelSnapshots());
        var definition = original.definitionSnapshot().orElseThrow(MetaGenerationReaderAuthority::denied);
        if (!index.jobId().equals(build.jobId()) || models.size() != 1 || !definition.models().contains(models.get(0))
                || !dependency.modelSignatureSha256().equals(models.get(0).signature())
                || !dependency.schemaSha256().equals(definition.declaration().schemaSha256())
                || !dependency.generatedColumnsSha256().equals(definition.declaration().generatedColumnsSha256())) {
            throw denied();
        }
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
                || read.columns().isEmpty() || !untransformed(read)) {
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

    // The managed INSERT compiler records an explicit observation for each source column.
    // Only a complete observation with no transformation is equivalent to an unfiltered source.
    static boolean untransformed(TablePermission read) {
        if (read.readMode() == AuthorizedReadMode.RAW_READ) return true;
        var policy = read.observedPolicy();
        return read.readMode() == AuthorizedReadMode.SECURITY_TRANSFORMED
                && policy.rowFilter().isEmpty() && policy.columnMasks().keySet().equals(read.columns())
                && policy.columnMasks().values().stream().noneMatch(Optional::isPresent);
    }

    private static AuthorizationDeniedException denied() {
        return new AuthorizationDeniedException("Generated ANN requires current raw source SELECT for this reader");
    }
}
