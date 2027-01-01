package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.RefreshDraft;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Intent;
import org.pangrova.metastore.client.TransferObject;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.security.api.secret.SecretResolver;

import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.function.Function;

/** Private metadata uses the serving catalog's exact route, never the definition provider. */
record MetaRefreshStorage(CoordinatorMetaCatalogAuthority.Access access, SecretResolver secrets,
                          Instant deadline, Runnable requireCurrent) {
    private static final int LIMIT = 1024 * 1024;

    static String root(Map<String, String> properties, String tenant, String execution) {
        String warehouse = properties.get("warehouse");
        StorageObjectScope.canonical("s3", warehouse);
        return warehouse.replaceAll("/+$", "") + "/__pangrova_materializations/"
                + Sha256Digests.sha256Hex(tenant) + "/" + Sha256Digests.sha256Hex(execution);
    }

    Intent write(Map<String, String> properties, RefreshDraft draft,
                 Function<MetaSourceObjects.Prepared, Intent> authorize) throws IOException {
        requireCurrent.run();
        var directory = StorageObjectScope.directory("s3", properties.get("warehouse"), draft.tableRoot());
        StorageObjectScope.object("s3", directory + "metadata", draft.metadataUri());
        var route = CatalogMetadataLocation.s3(properties, secrets, access.tenant(), draft.tableRoot(),
                ExactSourceReadContract.ICEBERG_REVISION_PROFILE);
        var bytes = draft.bytes();
        try (var provider = ObjectStoreProviders.openExplicit(route.profile())) {
            var objects = new MetaSourceObjects(route, provider);
            var prepared = objects.prepare(draft.metadataUri().substring(directory.length()), bytes,
                    Sha256Digests.sha256Hex(bytes), LIMIT);
            var intent = authorize.apply(prepared);
            var client = access.runtime().materializationAuthority().seeds();
            requireCurrent.run();
            MetaSourceObjects.committed(client.reserve(intent, deadline, access.workflow()));
            var proof = objects.transferVerified(prepared, intent, client, deadline, access.workflow(), requireCurrent);
            return intent.withMetadata(new TransferObject(proof.original(), prepared.digest()));
        }
    }
}
