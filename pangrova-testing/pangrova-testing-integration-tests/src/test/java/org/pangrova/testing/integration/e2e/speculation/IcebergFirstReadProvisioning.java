package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.connector.iceberg.IcebergConnectorFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metastore.client.MetaCallDeadline;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.HashSet;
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

    /** Reselect each signed name and then its exact original. Never reuse another input's witness. */
    void requirePublished(ProcessMetaAuthority meta, String coordinator, NativeProofRoles local) throws IOException {
        if (localProof != (local != null)) throw new IOException("Original archive allocation changed");
        var deployment = catalog.sourceDeclaration().deployment();
        var ids = new HashSet<UUID>();
        var roots = new HashSet<String>();
        var memberships = new HashSet<String>();
        var heads = new TreeMap<String, ProcessMetaAuthority.IcebergHead>();
        var deadlines = new java.util.ArrayList<MetaCallDeadline>();
        for (var table : tables.keySet()) {
            var head = meta.iceberg(coordinator, catalog.name(), "default", table);
            if (!head.deployment().equals(deployment) || head.snapshot() <= 0
                    || !ids.add(head.table()) || !roots.add(head.root())
                    || !head.root().startsWith(catalog.properties().get("warehouse") + "/")) {
                throw new IOException("Foreign or repeated ordinary Shuffle input " + table);
            }
            var original = meta.retainedIcebergOriginal(coordinator, deployment, "default", table,
                    head.table(), head.revision(), head.snapshot());
            var witness = original.nativeEvidence().orElseThrow(() ->
                    new IOException("Missing native membership of Shuffle input " + table));
            if (!head.root().equals(original.tableRoot()) || !head.metadata().uri().equals(original.metadataUri())
                    || !head.metadata().revision().equals(original.metadata())
                    || !head.metadata().sha256().equals(original.metadataSha256())
                    || !memberships.add(witness.originalMembershipDigest())) {
                throw new IOException("Changed or shared original witness for Shuffle input " + table);
            }
            if (local != null) {
                var workflow = MetaCallDeadline.start(original.expiresAt(), NativeProofRoles.SDK_TIMEOUT);
                local.requireMetadata(original, workflow);
                workflow.requireLive();
                heads.put(table, head);
                deadlines.add(workflow);
            }
        }
        // Finish the complete roster first. An earlier head can change while another
        // source's original is being observed. Compare the exact revisions again.
        for (var entry : heads.entrySet()) {
            if (!entry.getValue().equals(meta.iceberg(coordinator, catalog.name(), "default", entry.getKey()))) {
                throw new IOException("Published Iceberg head changed during first read of " + entry.getKey());
            }
        }
        deadlines.forEach(MetaCallDeadline::requireLive);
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
