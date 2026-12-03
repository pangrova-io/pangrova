package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.InputFile;
import org.pangrova.connector.iceberg.handle.IcebergFileTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergManifestTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.type.IcebergTypeMapper;
import org.pangrova.protocol.v2.IcebergReadableMetricField;

/** Pins the child manifests behind Iceberg's exact metadata-table schema. */
final class IcebergFileReadSelector {
    private IcebergFileReadSelector() {}

    static IcebergFileTableHandle select(IcebergTableHandle base, Table table) {
        return select(base, table, MetadataTableType.FILES);
    }

    static IcebergFileTableHandle selectEntries(IcebergTableHandle base, Table table) {
        return select(base, table, MetadataTableType.ENTRIES);
    }

    private static IcebergFileTableHandle select(IcebergTableHandle base, Table input, MetadataTableType kind) {
        var table = frozen(input);
        var list = IcebergManifestReadSelector.select(base, table);
        var schema = MetadataTableUtils.createMetadataTableInstance(table, kind).schema();
        var source = table.schema();
        var metrics = source.idToName().entrySet().stream()
                .filter(entry -> source.findType(entry.getKey()).isPrimitiveType())
                .sorted(Map.Entry.comparingByKey())
                .map(entry -> IcebergReadableMetricField.newBuilder()
                        .setSourceFieldId(entry.getKey()).setName(entry.getValue())
                        .setIcebergType(source.findType(entry.getKey()).toString()).build())
                .toList();
        // Only expose a computed struct when all of its bound types can be decoded.
        if (metrics.stream().map(IcebergReadableMetricField::getIcebergType)
                .anyMatch(type -> type.equals("unknown") || type.equals("timestamptz_ns"))) {
            var physical = schema.columns().stream().map(field -> field.name())
                    .filter(name -> !name.equals("readable_metrics")).toList();
            schema = schema.select(physical);
            metrics = List.of();
        }
        return new IcebergFileTableHandle(list, childObjects(list, table),
                IcebergTypeMapper.toPangrovaColumns(schema), kind == MetadataTableType.ENTRIES, metrics);
    }

    static Table frozen(Table table) {
        if (!(table instanceof HasTableOperations operations)) {
            throw new IllegalStateException("Iceberg file reads require table operations");
        }
        return new BaseTable(new StaticTableOperations(operations.operations().current(), table.io()), table.name());
    }

    static void validate(IcebergFileTableHandle bound, Table table) {
        IcebergManifestReadSelector.validate(bound.manifestSelection(), table);
        if (!bound.manifests().equals(childObjects(bound.manifestSelection(), table))) {
            throw new IllegalStateException("Selected Iceberg child manifests changed or expired");
        }
    }

    private static List<IcebergFileTableHandle.ManifestObject> childObjects(
            IcebergManifestTableHandle list, Table table) {
        if (list.empty()) {
            return List.of();
        }
        Snapshot snapshot = table.snapshot(list.snapshotId().orElseThrow());
        if (snapshot == null) {
            throw new IllegalStateException("Selected Iceberg snapshot expired");
        }
        List<IcebergFileTableHandle.ManifestObject> children = new ArrayList<>();
        for (ManifestFile manifest : snapshot.allManifests(table.io())) {
            IcebergManifestCompatibility.requireManifest(table.specs(), manifest);
            InputFile input = table.io().newInputFile(manifest.path());
            long length = input.getLength();
            if (length <= 0 || length != manifest.length()) {
                throw new IllegalStateException("Selected Iceberg child manifest length changed");
            }
            children.add(new IcebergFileTableHandle.ManifestObject(
                    manifest.path(), length, IcebergManifestReadSelector.digest(input, length),
                    manifest.partitionSpecId(), manifest.content().id()));
        }
        IcebergManifestReadSelector.validate(list, table);
        return List.copyOf(children);
    }
}
