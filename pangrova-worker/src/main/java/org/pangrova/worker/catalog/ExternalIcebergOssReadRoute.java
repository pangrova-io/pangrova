package org.pangrova.worker.catalog;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract.ExternalOssMetadataRoute;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.OssExecutionSettings;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Map;

/** Reconstructs only the immutable external OSS read route, before resolving any credential. */
record ExternalIcebergOssReadRoute(String root, ExternalOssMetadataRoute route) {
    private static final String PROFILE = "external-table-metadata-observation-v1";
    private static final int MAXIMUM_CREDENTIAL_LENGTH = 4096;

    static ExternalIcebergOssReadRoute requireOriginal(TaskRequest original, DataSplit selected,
            Map<String, String> raw) {
        var registration = selected.getExternalIcebergRead();
        String root = raw.get("external_read_root");
        if (!"iceberg".equals(selected.getCatalog().getConnectorProvider())
                || original.getSecurity().getTenantId().isBlank() || original.getSecurity().getPrincipal().isBlank()
                || !registration.getExternalRoot().equals(root)) {
            throw new SecurityException("External Iceberg read differs from its original catalog or tenant scope");
        }
        var route = CatalogStorageRoutingContract.externalOssMetadataRoute(raw);
        if (!route.endpoint().startsWith("https://")) {
            throw new SecurityException("External Iceberg Native OSS read requires its original TLS route");
        }
        var location = ObjectLocation.forRoot(PROFILE, StorageType.OSS, root,
                route.endpoint(), route.region(), Map.of(), route.options());
        String table = selected.getIcebergExactTableRoot();
        StorageObjectScope.contained("oss", root, table);
        for (var split : original.getSplitsList()) {
            if (!split.getCatalog().equals(selected.getCatalog())
                    || !split.getExternalIcebergRead().equals(registration)
                    || !split.getSourceId().equals(selected.getSourceId())
                    || !split.getSourceSnapshot().equals(selected.getSourceSnapshot())
                    || !split.getIcebergExactTableRoot().equals(table)) {
                throw new SecurityException("External Iceberg request differs from its one original registration");
            }
            var data = ExactSourceReadContract.inspectExternalIcebergMixedCandidate(split);
            StorageObjectScope.object("oss", table, split.getOpaqueLocation());
            location.requireRevisionPath(StorageType.OSS, data);
            for (var file : split.getFileDetail().getIceberg().getDeleteFilesList()) {
                StorageObjectScope.object("oss", table, file.getOpaqueLocation());
                var revision = ObjectRevisionCodec.decode(file.hasPositionDependency()
                        ? file.getPositionDependency().getOriginalRevision()
                        : file.getEqualityDependency().getOriginalRevision());
                location.requireRevisionPath(StorageType.OSS, revision);
            }
        }
        return new ExternalIcebergOssReadRoute(root, route);
    }

    ObjectStoreExecutionBinding project(CatalogExecutionBinding catalog, String tenant,
            Map<String, String> credentials) {
        return ObjectStoreExecutionBinding.newBuilder().setCatalog(catalog).setTenantId(tenant).setWarehouseUri(root)
                .setOss(OssExecutionSettings.newBuilder().setEndpoint(route.endpoint()).setRegion(route.region())
                        .setTlsEnabled(true).setPathStyleAccess(route.addressing().pathStyle())
                        .setAddressingMode(CatalogStorageRoutingContract.wireAddressing(route.addressing()))
                        .setAccessKey(required(credentials, "access-key-id"))
                        .setSecretKey(required(credentials, "secret-access-key"))
                        .setSecurityToken(credentials.containsKey("session-token")
                                ? required(credentials, "session-token") : ""))
                .build();
    }

    private static String required(Map<String, String> values, String key) {
        String value = values.get(key);
        if (value == null || value.isBlank() || value.length() > MAXIMUM_CREDENTIAL_LENGTH) {
            throw new IllegalArgumentException("External Iceberg Native route lacks its original tenant secret");
        }
        return value;
    }
}
