package org.pangrova.connector.iceberg;

import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.types.TypeUtil;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;
import org.pangrova.connector.iceberg.schema.IcebergSchemaBuilder;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergInitialSeed;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;

/** Official SDK empty seed; identity, encoding and one exact physical receipt stay format-local. */
final class IcebergInitialMetadata {
    private IcebergInitialMetadata() {}

    static boolean supports(ConnectorTableMetadata definition) {
        var properties = IcebergSchemaBuilder.declaredTableProperties(
                definition.typedColumns(), definition.properties());
        var schema = TypeUtil.assignIncreasingFreshIds(
                IcebergSchemaBuilder.buildIcebergSchema(definition.typedColumns(), properties));
        return !IcebergSchemaBuilder.buildPartitionSpec(schema, properties).isPartitioned()
                && IcebergSchemaBuilder.buildSortOrder(schema, properties).isUnsorted()
                && "2".equals(IcebergFormatVersions.creationProperties(schema, properties)
                        .getOrDefault("format-version", "2"));
    }

    static IcebergInitialSeed plan(SourceCatalogDeclaration declaration, ConnectorTableMetadata definition) {
        String root = declaration.properties().get("warehouse").replaceAll("/+$", "") + "/pg-" + UUID.randomUUID();
        return planAtExactRoot(declaration, definition, root);
    }

    static IcebergInitialSeed plan(SourceCatalogDeclaration declaration, ConnectorTableMetadata definition,
            IcebergInitialSeed.RootAllocation selected) {
        String warehouse = declaration.properties().get("warehouse").replaceAll("/+$", "");
        if (!warehouse.equals(selected.qualifiedWarehouse())) {
            throw new IllegalArgumentException("Original selected Iceberg warehouse differs");
        }
        return planAtExactRoot(declaration, definition, selected.tableRoot());
    }

    private static IcebergInitialSeed planAtExactRoot(SourceCatalogDeclaration declaration,
            ConnectorTableMetadata definition, String root) {
        var properties = IcebergSchemaBuilder.declaredTableProperties(
                definition.typedColumns(), definition.properties());
        var schema = TypeUtil.assignIncreasingFreshIds(
                IcebergSchemaBuilder.buildIcebergSchema(definition.typedColumns(), properties));
        var spec = IcebergSchemaBuilder.buildPartitionSpec(schema, properties);
        var order = IcebergSchemaBuilder.buildSortOrder(schema, properties);
        if (spec.isPartitioned() || !order.isUnsorted()) {
            throw new IllegalArgumentException(
                    "Original initial Iceberg role requires its ordinary unpartitioned table");
        }
        var tableProperties = IcebergFormatVersions.creationProperties(schema, properties);
        var location = IcebergReservedWritePlan.location(declaration, root);
        var metadata = TableMetadata.newTableMetadata(schema, spec, SortOrder.unsorted(), root, tableProperties);
        String uri = root + "/metadata/00000-" + metadata.uuid() + IcebergPublicationMetadata.extension(metadata);
        IcebergPublicationMetadata.requireWritable(metadata, uri);
        var output = new InMemoryOutputFile(uri);
        TableMetadataParser.write(metadata, output);
        byte[] wire = output.toByteArray();
        var seed = new IcebergInitialSeed(IcebergTableIdentity.of(metadata), location.profile().type(),
                new CatalogObjectMembership.Scope(location.revisionScopeSha256(), root), uri, wire,
                Sha256Digests.sha256Hex(wire));
        require(declaration, seed);
        return seed;
    }

    /** Exact immutable private draft readback; no SDK table UUID or bytes may be regenerated. */
    static IcebergInitialSeed reopen(SourceCatalogDeclaration declaration, IcebergInitialSeed.RootAllocation selected,
            ConnectorTableMetadata authorizedDefinition,
            org.pangrova.connector.api.metadata.table.TableIdentity identity, String metadataUri, String sha256,
            byte[] exactDraft) {
        String warehouse = declaration.properties().get("warehouse").replaceAll("/+$", "");
        if (!warehouse.equals(selected.qualifiedWarehouse()) || !selected.tableRoot().equals(identity.location())
                || UUID.fromString(identity.formatTableUuid()).version() != 4) {
            throw new IllegalArgumentException("Original selected Iceberg seed recovery identity differs");
        }
        var location = IcebergReservedWritePlan.location(declaration, selected.tableRoot());
        var original = new IcebergInitialSeed(identity, location.profile().type(),
                new CatalogObjectMembership.Scope(location.revisionScopeSha256(), selected.tableRoot()),
                metadataUri, exactDraft, sha256);
        require(declaration, original);
        var metadata = IcebergPublicationMetadata.read(new InMemoryInputFile(metadataUri, exactDraft));
        requireDeclaration(authorizedDefinition, metadata);
        String expectedUri = selected.tableRoot() + "/metadata/00000-" + metadata.uuid()
                + IcebergPublicationMetadata.extension(metadata);
        if (!expectedUri.equals(metadataUri)) {
            throw new IllegalArgumentException("Original selected Iceberg seed metadata name differs");
        }
        return original;
    }

    /** Match only the original immutable ordinary CREATE declaration, including
     * the pinned SDK's persisted property projection, without minting a new UUID or seed. */
    private static void requireDeclaration(ConnectorTableMetadata definition, TableMetadata metadata) {
        if (!supports(definition)) {
            throw new IllegalArgumentException("Original Iceberg CREATE declaration is not qualified");
        }
        var declared = IcebergSchemaBuilder.declaredTableProperties(definition.typedColumns(), definition.properties());
        var schema = TypeUtil.assignIncreasingFreshIds(
                IcebergSchemaBuilder.buildIcebergSchema(definition.typedColumns(), declared));
        var expected = new java.util.LinkedHashMap<String, String>();
        // Exact pinned official Iceberg new-table persistedProperties default.
        expected.put(org.apache.iceberg.TableProperties.PARQUET_COMPRESSION,
                org.apache.iceberg.TableProperties.PARQUET_COMPRESSION_DEFAULT_SINCE_1_4_0);
        IcebergFormatVersions.creationProperties(schema, declared).forEach((key, value) -> {
            if (!org.apache.iceberg.TableProperties.RESERVED_PROPERTIES.contains(key)) {
                expected.put(key, value);
            }
        });
        if (!schema.sameSchema(metadata.schema()) || !expected.equals(metadata.properties())
                || metadata.schemas().size() != 1 || metadata.specs().size() != 1
                || metadata.sortOrders().size() != 1 || !metadata.previousFiles().isEmpty()) {
            throw new IllegalArgumentException("Original Iceberg seed differs from authorized schema/properties");
        }
    }

    static void require(SourceCatalogDeclaration declaration, IcebergInitialSeed seed) {
        var location = IcebergReservedWritePlan.location(declaration, seed.scope().tableRoot());
        if (location.profile().type() != seed.provider()
                || !location.revisionScopeSha256().equals(seed.scope().namespaceId())) {
            throw new IllegalArgumentException("Initial Iceberg seed differs from the current exact route");
        }
        var metadata = IcebergPublicationMetadata.read(new InMemoryInputFile(seed.metadataUri(), seed.wire()));
        requireEmpty(seed, metadata);
    }

    private static void requireEmpty(IcebergInitialSeed seed, TableMetadata metadata) {
        if (!seed.metadataUri().equals(metadata.metadataFileLocation())
                || !seed.identity().equals(IcebergTableIdentity.of(metadata))
                || metadata.currentSnapshot() != null || !metadata.snapshots().isEmpty()
                || metadata.lastSequenceNumber() != 0 || metadata.formatVersion() != 2
                || metadata.spec().isPartitioned() || !metadata.sortOrder().isUnsorted()
                || !metadata.encryptionKeys().isEmpty()) {
            throw new IllegalArgumentException("Expected actual official empty ordinary Iceberg metadata");
        }
    }

    static CatalogObjectMembership.ExactReceipt write(SourceCatalogDeclaration declaration, IcebergInitialSeed seed,
            CatalogWriteObjectReservation.Authority authority, Map<String, String> resolvedCatalog,
            Path drafts, long spoolLimit) throws IOException {
        require(declaration, seed);
        var ledger = new IcebergReservedObjectWriter.BoundLedger(authority);
        seed.requirePlan(ledger.plan());
        IcebergReservedWritePlan.requireDeployment(declaration, ledger.plan());
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(declaration, seed.scope(), resolvedCatalog);
        var location = new ObjectLocation(profile, profile.prefix());
        var limit = IcebergReservedFileIO.Limits.boundedSpool(spoolLimit, spoolLimit);
        var limits = new IcebergReservedFileIO.Limits(limit, limit, 1024 * 1024, 4);
        try (var io = IcebergReservedFileIO.openBound(ledger, location, ObjectStoreProviders.openExplicit(profile),
                drafts, limits, Map.of())) {
            try (var output = io.newOutputFile(seed.metadataUri()).create()) {
                output.write(seed.wire());
            }
            var observed = io.freeze().get(seed.metadataUri());
            if (observed == null) throw new IllegalStateException("Original initial metadata has no actual receipt");
            var relative = seed.metadataUri().substring(seed.scope().tableRoot().length() + 1);
            var exact = new CatalogObjectMembership.ExactReceipt(seed.metadataUri(),
                    location.exactRevision(relative, observed.version(), observed.bytes()), observed.sha256());
            seed.requireReceipt(exact);
            return exact;
        }
    }

    static void verify(SourceCatalogDeclaration declaration, IcebergInitialSeed seed,
            CatalogObjectMembership.ExactReceipt receipt, Map<String, String> resolvedCatalog) throws IOException {
        require(declaration, seed);
        seed.requireReceipt(receipt);
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(declaration, seed.scope(), resolvedCatalog);
        var location = new ObjectLocation(profile, profile.prefix());
        try (var stores = ObjectStoreProviders.openExplicit(profile)) {
            String relative = seed.metadataUri().substring(seed.scope().tableRoot().length() + 1);
            ReservedObjectTransfer.verifyOriginal(stores.accessor(profile), location, relative,
                    new ReservedObjectTransfer.Intent(location.exactTarget(relative, receipt.revision().sizeBytes()),
                            seed.sha256()), receipt.revision(), () -> {});
        }
        try (var io = IcebergRetainedFileIO.open(seed.scope().tableRoot(), location,
                ObjectStoreProviders.openExplicit(profile), Map.of(seed.metadataUri(), receipt.revision()),
                1024 * 1024, 4)) {
            requireEmpty(seed, IcebergPublicationMetadata.read(io, seed.metadataUri()));
        }
    }
}
