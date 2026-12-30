package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedScalarInput;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.indexing.build.DataFileInfo;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IndexAuthorityClient.Directory;
import org.pangrova.security.api.secret.SecretResolver;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** One actual SDK source, reached exclusively through the original, tenant-authorized Meta object revisions. */
record MetaScalarOriginal(
        IcebergInputReader.Target target,
        IcebergInputReader.Input input,
        ConnectorReadSelection selection,
        MetaIcebergOriginals objects,
        java.util.Map<String, ManagedScalarInput.Selected> sources,
        java.util.Map<String, MetadataReceipt> data,
        List<MetadataReceipt> closure) {
    static Optional<MetaScalarOriginal> select(
            CoordinatorMetaCatalogAuthority.Access access,
            Directory directory,
            CatalogDescriptor catalog,
            QualifiedTableName name,
            SecretResolver secrets,
            ConnectorReadSelection selection,
            IcebergInputReader.Input input) {
        if (input.signedRosterSha256().isEmpty()
                || input.membershipSha256().isPresent()
                || input.members().size() > ManagedScalarInput.MAX_ORIGINAL_MEMBERS
                || input.rowFilter().isPresent()
                || input.columns().stream().anyMatch(c -> !c.readable() || c.requiresMask())) {
            return Optional.empty();
        }
        var scope = directory.scope();
        var target =
                new IcebergInputReader.Target(
                        scope.tenant(),
                        scope.principal(),
                        scope.authorizationRevision(),
                        scope.catalog(),
                        scope.incarnation(),
                        scope.catalogRevision(),
                        scope.schema(),
                        scope.table());
        if (!input.uuid().equals(directory.tableUuid())
                || !scope.catalog().equals(catalog.name())
                || scope.catalogRevision() != catalog.revision()
                || !scope.incarnation().equals(catalog.incarnationId())
                || !new QualifiedTableName(scope.catalog(), scope.schema(), scope.table())
                        .equals(name)
                || selection.snapshotId().orElseThrow() != input.snapshot().snapshotId()) {
            throw new IllegalArgumentException("Original scalar deployment or snapshot changed");
        }
        var objects = MetaIcebergOriginals.open(catalog.properties(), secrets, access, input);
        var roster = MetaScalarRoster.select(input, objects);
        if (roster.isEmpty()) return Optional.empty();
        var originals = roster.orElseThrow();
        var metadata = new java.util.ArrayList<MetadataReceipt>();
        metadata.add(objects.metadata());
        metadata.add(originals.list());
        metadata.addAll(originals.manifests());
        var bodies = objects.read(metadata);
        var selected =
                new SelectedTableRead(
                        scope.tenant(),
                        scope.principal(),
                        scope.authorizationRevision(),
                        new SourceCatalogDeployment(
                                scope.catalog(), scope.incarnation(), scope.catalogRevision()),
                        name,
                        selection.schemaIdentity().orElseThrow().tableIdentity(),
                        input.snapshot().headRevision(),
                        input.snapshot().snapshotId(),
                        input.snapshot().headSha256(),
                        objects.metadata());
        if (!(MetaIcebergOriginals.decoder() instanceof ManagedScalarInput sdk))
            return Optional.empty();
        try {
            var selectedFiles =
                    sdk.selectScalarFiles(
                            catalog.sourceDeclaration(),
                            selected,
                            selection,
                            bodies.get(0),
                            bodies.get(1),
                            bodies.subList(2, bodies.size()),
                            List.copyOf(originals.data().values()));
            var sources =
                    selectedFiles.stream()
                            .collect(
                                    java.util.stream.Collectors.toUnmodifiableMap(
                                            f -> f.file().path(), f -> f));
            if (!sources.keySet().equals(originals.data().keySet()))
                throw new SecurityException("Original SDK and signed data roster differ");
            var retained = new java.util.ArrayList<>(metadata);
            retained.addAll(originals.data().values());
            return Optional.of(
                    new MetaScalarOriginal(
                            target,
                            input,
                            selection,
                            objects,
                            sources,
                            originals.data(),
                            List.copyOf(retained)));
        } catch (IOException failure) {
            throw new CatalogBackendException(
                    "Cannot prove the original Iceberg scalar input", failure);
        }
    }

    List<DataFileInfo> files() {
        // The durable slot owner orders physical work by the exact URI digest, not by
        // SDK iteration order; the publication manifest later sorts by full data URI.
        return sources.values().stream()
                .map(ManagedScalarInput.Selected::file)
                .map(
                        file ->
                                new DataFileInfo(
                                        file.path(),
                                        file.rowCount(),
                                        file.sizeBytes(),
                                        file.format()))
                .sorted(
                        java.util.Comparator.comparing(
                                file ->
                                        org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                                                file.filePath())))
                .toList();
    }

    void requireCurrent() {
        var access = objects.access();
        var result =
                access.runtime()
                        .managedIcebergCatalogAuthority()
                        .inputs()
                        .read(
                                target,
                                Optional.of(input.uuid()),
                                Optional.of(input.snapshot()),
                                Optional.empty(),
                                access.deadline(),
                                access.workflow());
        if (input.nativeEvidence().isPresent()) {
            if (!(result instanceof IcebergInputReader.Input current)) throw new SecurityException("Missing original native scalar source");
            MetaIcebergNativeMembership.requireSameCut(input, current, access.workflow());
            access.requireLive();
            return;
        }
        if (!(result instanceof IcebergInputReader.Input current)
                || !current.uuid().equals(input.uuid())
                || !current.table().equals(input.table())
                || !current.snapshot().equals(input.snapshot())
                || !current.metadata().equals(input.metadata())
                || !current.metadataSha256().equals(input.metadataSha256())
                || !current.signedRosterSha256().equals(input.signedRosterSha256())
                || !current.members().equals(input.members())
                || !current.columns().equals(input.columns())
                || current.tagRevision() != input.tagRevision()
                || current.rowFilter().isPresent()
                || current.membershipSha256().isPresent()) {
            throw new SecurityException("Scalar input was revoked, replaced or superseded");
        }
        access.requireLive();
    }

    /** Meta is the durable attempt owner. The provider must prove non-revocable coverage of every original version. */
    Instant protect(Instant through) {
        requireCurrent();
        Instant proven = Instant.MAX;
        var route = objects.route();
        try (var providers = ObjectStoreProviders.openExplicit(route.profile())) {
            var accessor = providers.accessor(route.profile());
            for (var member : closure) {
                MetaIcebergOriginals.requireReceipt(objects.directory(), route, member);
                objects.access().requireLive();
                var horizon =
                        accessor.requireImmutableRetentionThrough(
                                route,
                                member.revision(),
                                through,
                                Duration.ofNanos(objects.access().workflow().remainingNanos()));
                if (horizon.isBefore(through))
                    throw new SecurityException("Original scalar source hold is too short");
                if (horizon.isBefore(proven)) proven = horizon;
            }
        }
        requireCurrent();
        return proven;
    }

    ColumnValueReader reader(List<String> indexedColumns) {
        var authorized = List.copyOf(indexedColumns);
        return new ColumnValueReader() {
            @Override
            public RowCursor readColumns(String path, List<String> columns) throws IOException {
                var data = MetaScalarOriginal.this.data.get(path);
                var source = sources.get(path);
                if (data == null || source == null || !columns.equals(authorized)) {
                    throw new SecurityException(
                            "Scalar reader differs from the authorized original file or columns");
                }
                requireCurrent();
                var route = objects.route();
                MetaIcebergOriginals.requireReceipt(objects.directory(), route, data);
                var cancellation =
                        ManagedExecutorFactory.newSingleThreadScheduledExecutor(
                                "index-original-read");
                try (var providers = ObjectStoreProviders.openExplicit(route.profile())) {
                    var bytes =
                            ExactObjectRangeTransfer.readVerifiedReservedWhole(
                                    providers.accessor(route.profile()),
                                    route,
                                    data.revision(),
                                    data.sha256(),
                                    data.revision().sizeBytes(),
                                    size -> {
                                        if (size != data.revision().sizeBytes()
                                                || size > ManagedScalarInput.MAX_FILE_BYTES) {
                                            throw new CatalogBackendException(
                                                    "Original scalar source exceeds its physical budget");
                                        }
                                    },
                                    () ->
                                            Duration.ofNanos(
                                                    objects.access().workflow().remainingNanos()),
                                    cancellation,
                                    objects.access()::requireLive);
                    requireCurrent();
                    return source.open(bytes, columns);
                } finally {
                    cancellation.shutdownNow();
                }
            }

            @Override
            public void close() {}
        };
    }
}
