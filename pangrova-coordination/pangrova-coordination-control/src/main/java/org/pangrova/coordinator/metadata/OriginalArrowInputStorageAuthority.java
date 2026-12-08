package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogReadAccess;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.write.NativeWriteBinder;

import java.net.URI;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;

/** Derives an attempt-private immutable original-input generation from the actual catalog deployment. */
public final class OriginalArrowInputStorageAuthority {
    private final CatalogReadAccess catalogs;

    /** Borrows the existing read authority; the catalog registry retains lifecycle ownership. */
    public OriginalArrowInputStorageAuthority(CatalogReadAccess catalogs) {
        this.catalogs = Objects.requireNonNull(catalogs);
    }

    /** Resolve a current exact catalog, after identity stamping and before V156 task issuance. */
    public ArtifactStorageAuthority resolve(TaskRequest task) {
        var output = original(task);
        var handle = catalogs.getCatalog(output.getCatalog().getCatalogName());
        if (handle.getState() != CatalogState.ACTIVE) {
            throw new IllegalStateException("Private original input requires an active catalog");
        }
        return resolve(handle.getDescriptor(), task);
    }

    static ArtifactStorageAuthority resolve(CatalogDescriptor descriptor, TaskRequest task) {
        var output = original(task);
        var tenant = task.getSecurity().getTenantId();
        if (descriptor.state() != CatalogState.ACTIVE || tenant.isBlank()
                || (!descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(tenant))
                || !CatalogExecutionBindingFactory.from(descriptor).equals(output.getCatalog())) {
            throw new IllegalArgumentException("Private original input differs from its exact catalog deployment");
        }
        var properties = descriptor.properties();
        CatalogStorageRoutingContract.requireS3Routing(properties);
        String warehouse = properties.getOrDefault("warehouse", "");
        if (URI.create(warehouse).getRawPath().isEmpty()) warehouse += "/";
        StorageObjectScope.object("s3", warehouse, output.getDatasetUri());
        String root = output.getDatasetUri() + "/"
                + NativeWriteBinder.attemptPrefix(output.getAllocationStagingPrefix(), task.getAttempt())
                + "/original-arrow";
        StorageObjectScope.object("s3", output.getDatasetUri(), root);
        var route = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                StorageType.S3, root, properties.get("native.storage.s3.endpoint"),
                properties.get("native.storage.s3.region"), Map.of(),
                Map.of("path-style-access", properties.get("native.storage.s3.path-style-access")));
        var authority = ArtifactStorageAuthority.newBuilder().setCatalog(output.getCatalog()).setRootUri(root)
                .setRequireS3Version(true).setExactRevisionScopeSha256(ByteString.copyFrom(
                        HexFormat.of().parseHex(route.revisionScopeSha256()))).build();
        ArtifactStorageAuthorityContract.validate(authority);
        return authority;
    }

    private static LanceWriteBinding original(TaskRequest task) {
        var output = task.getExecutionOptions().getWrite().getOutputBinding();
        if (!output.hasLance() || !output.getLance().hasOriginalInputAllocation()
                || output.getLance().hasOriginalInputTask()) {
            throw new IllegalArgumentException("Private original input requires an unissued connector allocation");
        }
        return output.getLance();
    }
}
