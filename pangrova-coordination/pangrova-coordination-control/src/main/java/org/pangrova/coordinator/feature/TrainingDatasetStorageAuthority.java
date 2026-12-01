package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import com.google.protobuf.ByteString;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.net.URI;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;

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
        var authority = ArtifactStorageAuthority.newBuilder()
                .setCatalog(CatalogExecutionBindingFactory.from(descriptor))
                .setRootUri(generationRoot)
                .setRequireS3Version("s3".equals(root.getScheme()));
        if (authority.getRequireS3Version()) {
            var location = exactLocation(authority.build(), descriptor, Map.of());
            authority.setExactRevisionScopeSha256(ByteString.copyFrom(
                    HexFormat.of().parseHex(location.revisionScopeSha256())));
        }
        return authority.build();
    }

    static ArtifactStorageAuthority requireCurrent(CatalogRegistry catalogs, Version version) {
        var export = version.export().orElseThrow();
        try {
            var stored = ArtifactStorageAuthority.parseFrom(
                    Base64.getDecoder().decode(export.storageAuthorityBase64()));
            var actual = bind(catalogs, TrainingDatasetSourceRetention.name(version.definition().source()),
                    TrainingDatasetSourceRetention.retainedSession(version), stored.getRootUri());
            // Historical deployments deliberately did not persist a filesystem scope proof.
            // Never upgrade an old receipt by interpreting the current configuration as newly observed evidence.
            if (stored.getExactRevisionScopeSha256().isEmpty()) {
                actual = actual.toBuilder().clearExactRevisionScopeSha256().build();
            }
            if (!actual.equals(stored)) {
                throw new AccessDeniedException(
                        "Training Dataset storage deployment differs from publication authority");
            }
            return stored;
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw new IllegalStateException("Invalid persisted Training Dataset storage authority", invalid);
        }
    }

    /** One literal filesystem route for submission and eventual historical reclamation. */
    static ObjectLocation exactLocation(ArtifactStorageAuthority authority, CatalogDescriptor descriptor,
            Map<String, String> credentials) {
        ArtifactStorageAuthorityContract.validate(authority);
        if (!authority.getRequireS3Version()
                || !CatalogExecutionBindingFactory.from(descriptor).equals(authority.getCatalog())) {
            throw new IllegalStateException("Artifact revision requires its original catalog deployment");
        }
        canonicalRoot(authority.getRootUri());
        var properties = descriptor.properties();
        CatalogStorageRoutingContract.requireS3Routing(properties);
        var location = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE, StorageType.S3,
                authority.getRootUri(), properties.get("native.storage.s3.endpoint"),
                properties.get("native.storage.s3.region"), credentials,
                Map.of("path-style-access", properties.get("native.storage.s3.path-style-access")));
        if (!authority.getExactRevisionScopeSha256().isEmpty()
                && !location.revisionScopeSha256().equals(
                        HexFormat.of().formatHex(authority.getExactRevisionScopeSha256().toByteArray()))) {
            throw new IllegalStateException("Artifact revision route differs from its persisted scope");
        }
        return location;
    }

    /** Pure receipt validation shared by publication and every admitted immutable read page. */
    static void requireOutput(ArtifactStorageAuthority authority, GenerationOutput output) {
        if (!ownsObject(authority, output.opaqueUri())
                || (authority.getRequireS3Version() && output.s3VersionId().isEmpty())) {
            throw new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Training Dataset export lacks exact scoped immutable object receipts");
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
