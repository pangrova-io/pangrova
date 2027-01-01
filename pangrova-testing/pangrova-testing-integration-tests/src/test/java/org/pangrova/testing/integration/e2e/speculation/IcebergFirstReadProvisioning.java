package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.connector.iceberg.IcebergConnectorFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

/** An explicit first-write and first-read roster for the exact ordinary tables in this isolated suite. */
record IcebergFirstReadProvisioning(CatalogDescriptor catalog, Map<String, List<String>> tables, boolean localProof) {
    IcebergFirstReadProvisioning {
        if (tables.isEmpty() || tables.size() > 16) throw new IllegalArgumentException("Expected an exact table roster");
        var accepted = new TreeMap<String, List<String>>();
        tables.forEach((name, columns) -> {
            if (!name.matches("[a-z_][a-z0-9_]*") || columns.isEmpty() || columns.size() > 128
                    || columns.stream().anyMatch(c -> !c.matches("[a-z_][a-z0-9_]*"))
                    || Set.copyOf(columns).size() != columns.size()) {
                throw new IllegalArgumentException("Invalid ordinary table declaration");
            }
            accepted.put(name, List.copyOf(columns));
        });
        tables = java.util.Collections.unmodifiableMap(accepted);
    }

    static IcebergFirstReadProvisioning of(IndependentStageStorage storage, String catalog,
            Map<String, List<String>> tables, NativeProofRoles local) {
        var properties = local == null
                ? ManagedDatasetCatalogFixture.properties(storage, catalog, storage.sourceBucket(), "warehouse")
                : ManagedDatasetCatalogFixture.nativeProperties(local, catalog);
        var descriptor = new CatalogDescriptor(catalog, CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                properties, "", Set.of(ProcessSecurityAuthority.TENANT), UUID.randomUUID().toString(), 1,
                CatalogDeploymentUse.SERVING, new IcebergConnectorFactory().storageContract());
        return new IcebergFirstReadProvisioning(descriptor, tables, local != null);
    }

    void install(ObjectLocation config, IndependentStageStorage storage, DataInputStream in, DataOutputStream out,
            Process child) throws Exception {
        var expected = localProof
                ? ManagedDatasetCatalogFixture.nativeProperties(storage.nativeProofRoles(), catalog.name())
                : ManagedDatasetCatalogFixture.properties(storage, catalog.name(), storage.sourceBucket(), "warehouse");
        if (!catalog.properties().equals(expected)) {
            throw new IllegalStateException("Managed catalog storage changed before enrollment");
        }
        FirstCatalogProvisioning.install(catalog, config, storage, in, out, child, descriptor -> {
            out.writeUTF(catalog.name());
            out.writeUTF(catalog.incarnationId());
            out.writeUTF(ManagedDatasetCatalogFixture.createStatement(catalog.name(), catalog.properties()));
            out.writeUTF(descriptor);
            out.writeByte(tables.size());
            for (var entry : tables.entrySet()) {
                out.writeUTF(entry.getKey());
                out.writeByte(entry.getValue().size());
                for (var column : entry.getValue()) out.writeUTF(column);
            }
        });
    }
}
