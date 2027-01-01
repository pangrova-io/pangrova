package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.metastore.client.MaterializationReaderClient;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Pin;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.MaterializationReaderClient.Observation;
import org.pangrova.metastore.client.MaterializationReaderClient.Request;
import org.pangrova.planner.metadata.catalog.PlanningCatalog;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.stream.Collectors;

/** Decode only the Native object committed by the original query's confirmed materialization pin. */
record MetaMaterializationNativeRead(MetaCatalogDeploymentProjection projection, SecretResolver secrets,
        CoordinatorMetaCatalogAuthority.Access access) implements MetaMaterializationReadAuthority.NativeRead {

    @Override public PlanningCatalog.Selection select(Request original, Observation observed, Pin pin) {
        access.requireLive();
        var capture = pin.capture();
        var catalog = access.catalog(pin.physical().catalog()).orElseThrow(MetaMaterializationNativeRead::denied);
        if (!catalog.incarnationId().equals(capture.catalogIncarnation())
                || catalog.revision() != capture.catalogRevision()) {
            throw denied();
        }
        projection.requireCurrent(access.tenant(), java.util.List.of(catalog));
        var descriptor = projection.getCatalogDescriptor(catalog.name()).filter(catalog::matches)
                .filter(MetaCatalogDeploymentProjection::managedIceberg)
                .orElseThrow(MetaMaterializationNativeRead::denied);
        var location = observed.protectedLocation().orElseThrow(MetaMaterializationNativeRead::denied);
        var receipt = new MetadataReceipt(location.metadataUri(), capture.metadataRevision(), capture.metadataSha256());
        var objects = MetaIcebergOriginals.open(descriptor.properties(), secrets, access, location.root(), receipt);
        var metadata = objects.primary();
        // The fields are obtained from the exact immutable SDK metadata, not
        // the user's SELECT list and not a current catalog resolve.
        var decoder = MetaIcebergOriginals.decoder();
        var fields = decoder.exactSnapshotFields(capture.tableUuid(), location.root(), capture.nativeSnapshot(), metadata);
        var target = new IcebergInputReader.Target(access.tenant(), access.principal(), access.revision(),
                capture.logical().catalog(), capture.catalogIncarnation(), capture.catalogRevision(),
                pin.physical().schema(), pin.physical().table());
        var snapshot = new IcebergInputReader.Snapshot(capture.nativeHeadRevision(), capture.nativeSnapshot(),
                capture.nativeHeadSha256());
        var result = access.runtime().managedIcebergCatalogAuthority().inputs().readMaterialization(
                target, capture.tableUuid(), snapshot, original, observed.pinRevision(), fields,
                access.deadline(), access.workflow());
        if (result instanceof IcebergInputReader.Unavailable rejection) {
            throw MetaMaterializationRejection.classify(rejection.reason());
        }
        var input = (IcebergInputReader.Input) result;
        if (!input.uuid().equals(capture.tableUuid()) || !input.snapshot().equals(snapshot)
                || !input.table().location().equals(location.root())
                || !input.table().metadataLocation().equals(location.metadataUri())
                || !input.metadata().equals(capture.metadataRevision())
                || !input.metadataSha256().equals(capture.metadataSha256())
                || input.membershipSha256().isEmpty() || input.nativeEvidence().isEmpty() || input.signedRosterSha256().isPresent()
                || input.rowFilter().isPresent()
                || input.columns().stream().anyMatch(column -> !column.readable() || column.requiresMask())
                || !input.columns().stream().collect(Collectors.toUnmodifiableMap(
                        IcebergInputReader.Column::id, IcebergInputReader.Column::name)).equals(fields)) {
            throw denied();
        }
        access.workflow().limit(input.expiresAt());
        var declaration = decoder.bind(new SchemaTableName(pin.physical().schema(), pin.physical().table()),
                capture.tableUuid(), location.root(), capture.nativeSnapshot(), fields, metadata);
        var originalContext = new Context(pin, original, observed, target, input, fields, metadata, objects,
                descriptor.sourceDeclaration(), access);
        var evidence = new SelectedTableRead(access.tenant(), access.principal(), access.revision(),
                new SourceCatalogDeployment(catalog.name(), catalog.incarnationId(), catalog.revision()),
                pin.physical(), declaration.schemaIdentity().orElseThrow().tableIdentity(),
                snapshot.headRevision(), snapshot.snapshotId(), snapshot.headSha256(), metadata.receipt(),
                java.util.Optional.of(originalContext));
        access.requireLive();
        projection.requireCurrent(access.tenant(), java.util.List.of(catalog));
        return new PlanningCatalog.Selection(declaration, evidence);
    }

    /** The original host-only reader request and exact SDK evidence, never reconstructed from a table name. */
    static final class Context implements SelectedTableRead.QueryPin {
        final Pin pin;
        final Request request;
        final Observation observation;
        final IcebergInputReader.Target target;
        final IcebergInputReader.Input input;
        final Map<Integer, String> fields;
        final MetadataObject metadata;
        final MetaIcebergOriginals objects;
        final SourceCatalogDeclaration catalog;
        final CoordinatorMetaCatalogAuthority.Access access;

        Context(Pin pin, Request request, Observation observation, IcebergInputReader.Target target,
                IcebergInputReader.Input input, Map<Integer, String> fields, MetadataObject metadata,
                MetaIcebergOriginals objects, SourceCatalogDeclaration catalog, CoordinatorMetaCatalogAuthority.Access access) {
            this.pin = pin;
            this.request = request;
            this.observation = observation;
            this.target = target;
            this.input = input;
            this.fields = Map.copyOf(fields);
            this.metadata = metadata;
            this.objects = objects;
            this.catalog = catalog;
            this.access = access;
        }

        @Override public String queryId() { return pin.owner().anchor().executionId(); }

        @Override public String toString() { return "MaterializationQueryPin(" + queryId() + ")"; }

        @Override public boolean equals(Object other) {
            return other instanceof Context that && pin.equals(that.pin) && request.equals(that.request)
                    && fields.equals(that.fields) && input.snapshot().equals(that.input.snapshot());
        }

        @Override public int hashCode() { return java.util.Objects.hash(pin, request, input.snapshot(), fields); }

        Observation currentObservation() {
            access.requireLive();
            var result = access.runtime().materializationAuthority().readers().read(request, access.deadline(), access.workflow());
            if (!(result instanceof Observation actual) || actual.pinRevision() != observation.pinRevision()
                    || !actual.selection().equals(observation.selection())
                    || !actual.protectedLocation().equals(observation.protectedLocation())
                    || !actual.request().equals(observation.request())) throw denied();
            access.workflow().limit(actual.observationExpiresAt());
            return actual;
        }

        IcebergInputReader.Input reselect() {
            var original = currentObservation();
            var result = access.runtime().managedIcebergCatalogAuthority().inputs().readMaterialization(
                    target, input.uuid(), input.snapshot(), request, original.pinRevision(), fields,
                    access.deadline(), access.workflow());
            if (!(result instanceof IcebergInputReader.Input actual) || actual.nativeEvidence().isEmpty()
                    || !actual.uuid().equals(input.uuid()) || !actual.table().equals(input.table())
                    || !actual.snapshot().equals(input.snapshot()) || !actual.metadata().equals(input.metadata())
                    || !actual.metadataSha256().equals(input.metadataSha256())
                    || !actual.membershipSha256().equals(input.membershipSha256())
                    || !actual.columns().equals(input.columns()) || actual.rowFilter().isPresent()) throw denied();
            var before = input.nativeEvidence().orElseThrow();
            var after = actual.nativeEvidence().orElseThrow();
            if (!before.namespace().equals(after.namespace()) || !before.exactRevision().equals(after.exactRevision())
                    || !before.originalObjectSha256().equals(after.originalObjectSha256())) throw denied();
            access.workflow().limit(actual.expiresAt());
            return actual;
        }

        /** Only the complete traversal below can attest an empty snapshot for this exact pin. */
        final class SnapshotFiles {
            private final SelectedTableRead selection;
            private final List<QuerySplit> splits;

            private SnapshotFiles(SelectedTableRead selection, List<QuerySplit> splits) {
                this.selection = selection;
                this.splits = List.copyOf(splits);
            }

            Context context() { return Context.this; }
            SelectedTableRead selected() { return selection; }
            List<QuerySplit> splits() { return splits; }
        }

        SnapshotFiles plan(SelectedTableRead selected, MetaIcebergNativeMembership archive) {
            if (selected.queryPin().orElse(null) != this || !selected.name().equals(pin.physical())
                    || !selected.metadata().equals(metadata.receipt())) throw denied();
            var provider = input.metadata().provider();
            String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
            String root = input.table().location();
            var members = new ManagedIcebergDeclaration.NativeReadMembers() {
                @Override public long memberCount() { return input.nativeEvidence().orElseThrow().originalMemberCount(); }

                @Override public MetadataReceipt member(String uri) throws IOException {
                    var found = archive.find(input, uri, Context.this::reselect, access.workflow()).orElseThrow(
                            MetaMaterializationNativeRead::denied);
                    var exactUri = StorageObjectScope.object(scheme, root, found.uri());
                    if (!exactUri.equals(uri) || !found.namespaceId().equals(input.metadata().scopeSha256())) throw denied();
                    String key = StorageObjectScope.canonical(scheme, exactUri).getRawPath().substring(1);
                    var version = new ExactObjectRevision(provider, found.namespaceId(), key, found.version(), found.bytes());
                    return new MetadataReceipt(exactUri, version, found.sha256());
                }

                @Override public MetadataObject metadata(MetadataReceipt receipt, long budget) {
                    if (receipt.revision().sizeBytes() > budget) throw denied();
                    reselect();
                    return objects.read(List.of(receipt)).get(0);
                }
            };
            try {
                var result = MetaIcebergOriginals.decoder().planNativeSnapshotFiles(catalog, selected, metadata, members);
                var splits = result.stream().map(split -> {
                    DataSplit wire = CanonicalConnectorSplit.from(split);
                    var revision = ExactSourceReadContract.require(wire);
                    if (!wire.getIcebergExactTableRoot().equals(root)
                            || wire.getFileDetail().getIceberg().getSnapshotId() != input.snapshot().snapshotId()
                            || wire.getStartOffset() != 0 || wire.getLength() != revision.sizeBytes()) throw denied();
                    return QuerySplit.fromScanMetadata(wire, List.of(wire.getOpaqueLocation()),
                            split.estimatedScanBytes(), split.estimatedScanRows());
                }).toList();
                reselect();
                // An empty list here is a positively verified original SDK
                // snapshot closure, never a failed membership read.
                return new SnapshotFiles(selected, splits);
            } catch (IOException failure) {
                throw new IllegalStateException("Cannot verify original materialization snapshot members", failure);
            }
        }
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Materialization Native input differs from the confirmed query pin");
    }
}
