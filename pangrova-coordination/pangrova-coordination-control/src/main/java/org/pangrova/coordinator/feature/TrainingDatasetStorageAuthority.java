package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.net.URI;
import java.util.Base64;

/** Explicit first-cohort storage scope: exact catalog deployment and immutable generation prefix. */
final class TrainingDatasetStorageAuthority {
    private TrainingDatasetStorageAuthority() {}

    static ArtifactStorageAuthority bind(CatalogRegistry catalogs, QualifiedTableName source,
            ConnectorSession actor, String generationRoot) {
        var handle = catalogs.getCatalog(source.catalog());
        var descriptor = handle.getDescriptor();
        String tenant = actor.getProperties().get("tenant_id");
        if (handle.getState() != CatalogState.ACTIVE || !actor.getCatalog().orElse("").equals(descriptor.name())
                || tenant == null || tenant.isBlank()
                || (!descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(tenant))) {
            throw new AccessDeniedException("Training Dataset storage requires an active tenant-authorized catalog");
        }
        String warehouse = descriptor.properties().getOrDefault("warehouse", "");
        var root = canonicalRoot(generationRoot);
        var allowed = canonicalRoot(warehouse);
        if (!isStrictChild(allowed, root)) {
            throw new IllegalArgumentException(
                    "Training Dataset artifact root must be under its exact catalog warehouse; "
                    + "configure the artifact storage root within that warehouse");
        }
        if ("s3".equals(root.getScheme())) {
            CatalogStorageRoutingContract.requireS3Routing(descriptor.properties());
        }
        return ArtifactStorageAuthority.newBuilder()
                .setCatalog(CatalogExecutionBindingFactory.from(descriptor))
                .setRootUri(generationRoot)
                .setRequireS3Version("s3".equals(root.getScheme()))
                .build();
    }

    static ArtifactStorageAuthority requireCurrent(CatalogRegistry catalogs, Version version) {
        var export = version.export().orElseThrow();
        try {
            var stored = ArtifactStorageAuthority.parseFrom(
                    Base64.getDecoder().decode(export.storageAuthorityBase64()));
            var actual = bind(catalogs, TrainingDatasetSourceRetention.name(version.definition().source()),
                    TrainingDatasetSourceRetention.retainedSession(version), stored.getRootUri());
            if (!actual.equals(stored)) {
                throw new AccessDeniedException(
                        "Training Dataset storage deployment differs from publication authority");
            }
            return stored;
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw new IllegalStateException("Invalid persisted Training Dataset storage authority", invalid);
        }
    }

    static boolean ownsObject(ArtifactStorageAuthority authority, String uri) {
        return isStrictChild(canonicalRoot(authority.getRootUri()), canonicalRoot(uri));
    }

    static URI canonicalRoot(String value) {
        if (value == null || value.isBlank() || value.indexOf('%') >= 0 || value.indexOf('\\') >= 0) {
            throw new IllegalArgumentException("Training Dataset storage URI must be an unambiguous absolute path");
        }
        URI uri = URI.create(value);
        if (uri.getScheme() == null) {
            if (!uri.getPath().startsWith("/")) {
                throw new IllegalArgumentException("Training Dataset local storage path must be absolute");
            }
            uri = URI.create("file:" + value);
        }
        requireAbsoluteObjectPath(uri);
        return uri;
    }

    private static void requireAbsoluteObjectPath(URI uri) {
        if ((!uri.getScheme().equals("s3") && !uri.getScheme().equals("file"))
                || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null
                || uri.getPath() == null || !uri.getPath().startsWith("/")
                || !uri.normalize().equals(uri) || uri.getRawPath().contains("//")
                || ("s3".equals(uri.getScheme()) && (uri.getHost() == null || uri.getPort() != -1))
                || ("file".equals(uri.getScheme()) && uri.getAuthority() != null)) {
            throw new IllegalArgumentException("Unsupported or ambiguous Training Dataset storage URI");
        }
    }

    private static boolean isStrictChild(URI root, URI child) {
        String prefix = root.getPath().replaceAll("/+$", "") + "/";
        return root.getScheme().equals(child.getScheme())
                && java.util.Objects.equals(root.getAuthority(), child.getAuthority())
                && child.getPath().startsWith(prefix) && child.getPath().length() > prefix.length();
    }
}
