package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.metastore.client.PaimonCatalogClient;
import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

/** Binds one exact unpublished SDK schema to its table identity and verified storage route. */
record PaimonSchema(PaimonRetainedPublication.Root root, PaimonInitialSchema seed) {
    static <T> T installed(Optional<Path> pluginDirectory, Function<PaimonCatalogFormat, T> action) {
        try (var inventory = ConnectorPluginInventory.open(PaimonSchema.class.getClassLoader(),
                ConnectorRole.COORDINATOR, pluginDirectory, ConnectorServiceContracts.INSTANCE);
                var lease = inventory.acquireService(ConnectorFormat.PAIMON.connectorId(), PaimonCatalogFormat.class)
                        .orElseThrow(() -> new IllegalStateException("Paimon catalog format is not installed"))) {
            return lease.call(action);
        }
    }

    static String root(Map<String, String> resolved, UUID uuid) {
        var warehouse = resolved.get("warehouse");
        if (warehouse == null || warehouse.isBlank()) throw new IllegalArgumentException("Missing Paimon warehouse");
        return warehouse.replaceAll("/+$", "") + "/pg-" + uuid;
    }

    static PaimonSchema restore(PaimonCatalogFormat format, Map<String, String> resolved,
            PaimonCatalogClient.Schema row) {
        var tableRoot = root(resolved, row.uuid());
        if (!tableRoot.equals(row.root())) throw new SecurityException("Paimon root differs from its deployment");
        var scope = format.scope(resolved, tableRoot);
        return restoreOriginal(scope, row);
    }

    /** Reopen Meta's original native namespace without resolving a tenant's provider credentials. */
    static PaimonSchema restoreOriginal(org.pangrova.protocol.catalog.CatalogObjectMembership.Scope scope,
            PaimonCatalogClient.Schema row) {
        String tableRoot = row.root();
        if (!scope.tableRoot().equals(tableRoot) || !Sha256Digests.equalSha256(
                Sha256Digests.sha256Hex(scope.namespaceId()), row.storageNamespaceSha256())) {
            throw new SecurityException("Paimon retained namespace differs from the declaration");
        }
        var deployment = new SourceCatalogDeployment(row.catalog(), row.incarnation(), row.catalogRevision());
        var root = new PaimonRetainedPublication.Root(deployment, row.tenant(), row.uuid(), "main",
                row.schema(), row.table(), scope, row.schemaId(), row.fingerprint());
        var original = PaimonInitialSchema.restore(row.fingerprint(),
                PaimonInitialSchema.expectedUri(tableRoot, row.schemaId()), row.schemaJson(), row.schemaSha256());
        return new PaimonSchema(root, original);
    }

    static void requireVersion(PaimonInitialSchema schema, String root, long revision) {
        if (!schema.objectUri().equals(PaimonInitialSchema.expectedUri(root, revision))) {
            throw new IllegalArgumentException("Paimon schema belongs to a different root or revision");
        }
        if (schema.wire().length > PaimonCatalogClient.MAX_SCHEMA_BYTES) {
            throw new IllegalArgumentException("Meta Paimon schema exceeds 48 KiB");
        }
    }
}
