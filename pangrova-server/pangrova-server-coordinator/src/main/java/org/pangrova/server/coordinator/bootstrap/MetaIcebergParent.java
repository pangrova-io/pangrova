package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.net.URI;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Collectors;

/** Verifies the current catalog identity, ACL and signed object versions before opening the SDK parent. */
record MetaIcebergParent(IcebergCompactionAdmission admission, IcebergInputReader.Target target,
        IcebergInputReader.Input input, SourceCatalogDeclaration declaration) {
    static Optional<MetaIcebergParent> select(CoordinatorMetaRuntime runtime, CatalogDescriptor descriptor,
            SecretResolver secrets, SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        var name = key.table();
        var access = new CoordinatorMetaCatalogAuthority(runtime).compactionAccess(key.tenant(), principal,
                descriptor.name(), name.schema(), name.table());
        if (!MetaCatalogDeploymentProjection.managedIceberg(descriptor)
                || access.catalog(descriptor.name()).filter(item -> item.matches(descriptor)).isEmpty()) {
            throw new CatalogBackendException("Managed compaction catalog changed");
        }
        var target = new IcebergInputReader.Target(key.tenant(), principal, access.revision(), descriptor.name(),
                descriptor.incarnationId(), descriptor.revision(), name.schema(), name.table());
        var observed = runtime.managedIcebergCatalogAuthority().inputs().read(target, Optional.of(run.tableId()),
                Optional.empty(), Optional.empty(), access.deadline(), access.workflow());
        if (!(observed instanceof IcebergInputReader.Input input)) {
            throw new CatalogBackendException("Managed Iceberg compaction parent unavailable");
        }
        if (!run.tableId().equals(input.uuid()) || input.rowFilter().isPresent()
                || input.columns().stream().anyMatch(column -> !column.readable() || column.requiresMask())) {
            throw new AccessDeniedException("Compaction requires the original table and unrestricted columns");
        }
        if (input.signedRosterSha256().isEmpty()) return Optional.empty();
        var metadata = MetaIcebergOriginals.open(descriptor.properties(), secrets, access, input).primary();
        var fields = input.columns().stream().collect(Collectors.toUnmodifiableMap(
                IcebergInputReader.Column::id, IcebergInputReader.Column::name));
        var root = input.table().location();
        var snapshot = input.snapshot().snapshotId();
        var write = MetaIcebergOriginals.decoder().retainedWrite(input.uuid(), root, snapshot,
                fields, metadata, key.tenant(), run.versionBefore());
        var declaration = descriptor.sourceDeclaration();
        var scope = new CatalogObjectMembership.Scope(input.metadata().scopeSha256(), root);
        var plan = new CatalogWriteObjectReservation.Plan(write.executionId(), write.fingerprint(),
                declaration.deployment(), key.tenant(), name.schema(), name.table(), run.tableId(),
                input.uuid(), write.baseSnapshot(), input.metadata().provider(), scope);
        var members = new TreeMap<String, Receipt>(Utf8Order::compareUnsigned);
        var uri = input.table().metadataLocation();
        members.put(uri, new CatalogObjectMembership.ExactReceipt(uri, input.metadata(),
                input.metadataSha256()).toMembershipReceipt(scope));
        var bucket = URI.create(root).resolve("/").toASCIIString();
        for (var member : input.members()) {
            var object = member.object();
            String path = bucket + object.revision().objectKey();
            var receipt = new CatalogObjectMembership.ExactReceipt(path, object.revision(),
                    object.contentSha256()).toMembershipReceipt(scope);
            if (members.putIfAbsent(path, receipt) != null) {
                throw new IllegalStateException("Duplicate managed Iceberg member");
            }
        }
        var membership = CatalogObjectMembership.retained(scope, members.values().iterator());
        var parent = new IcebergCatalogPublication.Retained(plan, uri, snapshot, write.sequence(),
                membership.digest(scope), members);
        access.requireLive();
        return Optional.of(new MetaIcebergParent(new IcebergCompactionAdmission(principal, run, parent),
                target, input, declaration));
    }
}
