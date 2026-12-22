package org.pangrova.connector.iceberg;

import com.google.protobuf.ByteString;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.FrozenRangeReader;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.FrozenRead;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReader;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.ExternalIcebergReadRegistration;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Optional;
import java.util.function.Consumer;

/** Official SDK planning from the authorized exact external bytes; never opens a catalog table. */
final class IcebergExternalFrozenPlanner {
    private static final int MAXIMUM_SPLITS = 1024;
    private static final int MAXIMUM_DIRECT_DEPENDENCIES = 64;
    private static final int MAXIMUM_OBJECT_OCCURRENCES = 1024;

    private IcebergExternalFrozenPlanner() {}

    static ConnectorReadSelection bindDeclaration(ExternalIcebergReadSnapshot original, MetadataReader reader,
            Consumer<Optional<TableIdentity>> check) throws IOException {
        java.util.Objects.requireNonNull(check, "External Iceberg requires the original SELECT ACL");
        var expected = original.members().stream().filter(member -> original.metadataUri().equals(member.uri()))
                .findFirst().orElseThrow();
        var object = reader.read(original.metadataUri(), expected.revision().sizeBytes());
        if (!expected.equals(object.receipt())) {
            throw new IOException("External Iceberg declaration differs from its fixed primary metadata receipt");
        }
        var metadata = IcebergPublicationMetadata.read(new InMemoryInputFile(expected.uri(), object.bytes()));
        var name = original.key().table();
        try (var metadataOnly = new IcebergExternalPlanningFileIO(original, (member, offset, length) -> {
            throw new IOException("A frozen Iceberg declaration may read only the original primary metadata");
        })) {
            var table = new BaseTable(new StaticTableOperations(metadata, metadataOnly),
                    name.schema() + "." + name.table());
            var selector = IcebergTableHandleFactory.fromTableWithSnapshot(
                    name.schema(), name.table(), table, original.snapshot());
            return IcebergReadBinder.bindExternalReadOnly(table, selector, original, check);
        }
    }

    static FrozenRead plan(ExternalIcebergReadSnapshot original, SourceCatalogDeclaration catalog,
            IcebergTableHandle selector, String externalRoot, SplitPlanningBudget budget,
            int maximumFooterBytes, FrozenRangeReader reader, Consumer<Optional<TableIdentity>> check)
            throws IOException {
        if (!original.deployment().equals(catalog.deployment())) {
            throw new IllegalArgumentException("External Iceberg plan differs from its original catalog deployment");
        }
        java.util.Objects.requireNonNull(check, "External Iceberg requires the original SELECT ACL");
        budget.check(0);
        var footers = new IcebergRetainedEqualityProjection.FooterBudget(maximumFooterBytes);
        int granted = budget.encodedMetadata().reserve(maximumFooterBytes);
        if (granted != maximumFooterBytes) {
            budget.encodedMetadata().refund(granted);
            throw new IOException("External Iceberg planning lacks its original footer budget");
        }
        try (var io = new IcebergExternalPlanningFileIO(original, reader)) {
            var tableName = original.key().table();
            String qualified = catalog.deployment().catalog() + "." + tableName.schema() + "." + tableName.table();
            var metadata = IcebergPublicationMetadata.read(io, original.metadataUri());
            var table = new BaseTable(new StaticTableOperations(metadata, io), qualified);
            var selected = IcebergReadBinder.bindExternalReadOnly(table, selector, original, check);
            var bound = (IcebergTableHandle) selected.handle();
            IcebergReadBinder.validateExternalReadOnly(table, bound, selected, original);
            var snapshot = metadata.snapshot(original.snapshot());
            IcebergManifestCompatibility.requireSelected(table, snapshot);
            var schema = snapshot.schemaId() == null ? null : metadata.schemasById().get(snapshot.schemaId());
            if (schema == null) throw new IOException("Original external Iceberg snapshot has no exact schema");
            var binding = IcebergRetainedFileScan.retainedBinding(catalog);
            var mappings = IcebergRetainedFileScan.retainedMappings(table, schema);
            var converter = new IcebergTaskToSplit(new IcebergExpressionToSubstrait());
            var marker = ExternalIcebergReadRegistration.newBuilder().setExternalRoot(externalRoot)
                    .setRegistrationId(original.registrationId())
                    .setRegistrationSha256(ByteString.copyFrom(HexFormat.of().parseHex(original.registrationSha256())))
                    .build();
            var splits = new ArrayList<ConnectorSplit>();
            var seen = new HashSet<String>();
            long occurrences = 0;
            try (var tasks = table.newScan().useSnapshot(original.snapshot()).planFiles()) {
                for (var task : tasks) {
                    int direct = task.deletes().size();
                    occurrences = Math.addExact(occurrences, 1L + direct);
                    if (splits.size() >= MAXIMUM_SPLITS || direct > MAXIMUM_DIRECT_DEPENDENCIES
                            || occurrences > MAXIMUM_OBJECT_OCCURRENCES) {
                        throw new IOException("External Iceberg split plan exceeds its bounded dependency roster");
                    }
                    budget.check(splits.size() + 1L);
                    if (!seen.add(task.file().location())) {
                        throw new IOException("Duplicate data file in the frozen external Iceberg plan");
                    }
                    var inputs = IcebergRetainedEqualityInputs.inspectExact(task, schema, original.sequence(),
                            io::receipt, io, io::requireRevision, footers, true);
                    if (inputs.positions().isEmpty()) {
                        throw new IOException("Original external Iceberg plan is not entirely mixed-delete");
                    }
                    var base = converter.retainedEqualityBase(task, qualified, original.snapshot(),
                            schema, mappings, binding, original.tableRoot(), inputs);
                    var sealed = ExactSourceReadContract.sealExternalIcebergMixedCandidate(
                            base, inputs.dependencyDetails(), marker);
                    splits.add(new IcebergRetainedFileScan.EqualitySelectedSplit(
                            sealed, task.estimatedRowsCount(), task.sizeBytes()));
                }
            }
            budget.check(splits.size());
            return new FrozenRead(selected, splits);
        } finally {
            budget.encodedMetadata().refund(footers.remaining());
        }
    }
}
