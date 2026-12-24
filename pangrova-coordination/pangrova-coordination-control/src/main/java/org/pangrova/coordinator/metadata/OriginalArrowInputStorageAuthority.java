package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogReadAccess;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.catalog.NativeWriteBinder;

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
        boolean oss = output.getDatasetUri().startsWith("oss://");
        boolean typed = output.hasBaseSnapshot() && output.getBaseSnapshot().getClosureProfileValue() != 0;
        if (oss && !typed) {
            boolean create = output.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                    && output.getExpectedReadVersion() == 0 && !output.hasBaseSnapshot();
            boolean append = output.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                    && output.getExpectedReadVersion() > 0 && output.hasBaseSnapshot();
            if (!create && !append) {
                throw new IllegalArgumentException("Original OSS Blob input requires its private exact allocation");
            }
            if (output.getOriginalInputAllocation().hasRetainedMedia()) {
                org.pangrova.protocol.catalog.NativeLanceBlobCodec.requireOriginalInput(
                        output.getOriginalInputAllocation().getRetainedMedia(), output);
            }
        }
        if (oss) CatalogStorageRoutingContract.requireOssRouting(properties);
        else CatalogStorageRoutingContract.requireS3Routing(properties);
        String scheme = oss ? "oss" : "s3";
        String warehouse = properties.getOrDefault("warehouse", "");
        if (URI.create(warehouse).getRawPath().isEmpty()) warehouse += "/";
        StorageObjectScope.object(scheme, warehouse, output.getDatasetUri());
        String root = output.getDatasetUri() + "/"
                + NativeWriteBinder.attemptPrefix(output.getAllocationStagingPrefix(), task.getAttempt())
                + "/original-arrow";
        StorageObjectScope.object(scheme, output.getDatasetUri(), root);
        String prefix = "native.storage." + scheme + ".";
        var options = oss ? CatalogStorageRoutingContract.ordinaryOssWriteOptions(properties)
                : Map.of("path-style-access", properties.get(prefix + "path-style-access"));
        if (typed) {
            requireExtentParent(output, task.getAttempt().getQueryOrJobId(), tenant, oss, properties, prefix, options);
        } else if (oss && output.hasBaseSnapshot()) {
            var accepted = SourceSnapshotCodec.decode(output.getBaseSnapshot(), output.getCatalog());
            var source = ObjectLocation.forRoot(
                    org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                    StorageType.OSS, output.getDatasetUri(), properties.get(prefix + "endpoint"),
                    properties.get(prefix + "region"), Map.of(), options);
            if (!accepted.tenant().equals(tenant) || !accepted.datasetUri().equals(output.getDatasetUri())
                    || accepted.version() != output.getExpectedReadVersion()
                    || !org.pangrova.common.crypto.Sha256Digests.equalSha256(
                            accepted.exactRevisionScopeSha256(), source.revisionScopeSha256())) {
                throw new IllegalArgumentException("Original OSS Blob input differs from its accepted parent route");
            }
        }
        var route = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                oss ? StorageType.OSS : StorageType.S3, root, properties.get(prefix + "endpoint"),
                properties.get(prefix + "region"), Map.of(), options);
        var builder = ArtifactStorageAuthority.newBuilder().setCatalog(output.getCatalog()).setRootUri(root)
                .setRequireS3Version(!oss).setExactRevisionScopeSha256(ByteString.copyFrom(
                        HexFormat.of().parseHex(route.revisionScopeSha256())));
        if (oss) builder.setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS);
        var authority = builder.build();
        if (oss) ArtifactStorageAuthorityContract.validateQualifiedVersionedCandidate(authority);
        else ArtifactStorageAuthorityContract.validate(authority);
        return authority;
    }

    /** Same original typed accepted source, including only its exact supported retained input. */
    private static void requireExtentParent(LanceWriteBinding output, String executionId, String tenant, boolean oss,
            Map<String, String> properties, String prefix, Map<String, String> options) {
        var allocation = output.getOriginalInputAllocation();
        if (!output.getUnknownFields().asMap().isEmpty() || !allocation.getUnknownFields().asMap().isEmpty()
                || output.hasOrdinaryFile() || (allocation.hasRetainedMedia() && allocation.hasRetainedFile())
                || (oss && allocation.hasRetainedFile())
                || output.getOperation() != LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                || output.getExpectedReadVersion() < 1) {
            throw new IllegalArgumentException("Original typed Blob input requires its exact supported APPEND");
        }
        var accepted = SourceSnapshotCodec.decodeExtent(output.getBaseSnapshot(), output.getCatalog());
        // Revalidate the original stable source and actual accepted provider route, not just the marker.
        LanceBlobExtentProfile.sourceScope(accepted);
        var source = ObjectLocation.forRoot(
                org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                oss ? StorageType.OSS : StorageType.S3, output.getDatasetUri(), properties.get(prefix + "endpoint"),
                properties.get(prefix + "region"), Map.of(), options);
        if (!accepted.tenant().equals(tenant) || !accepted.datasetUri().equals(output.getDatasetUri())
                || accepted.version() != output.getExpectedReadVersion()
                || !output.getBaseSnapshot().getPhysicalSchemaSha256().equals(output.getSchemaFenceSha256())
                || !SourceSnapshotCodec.encodeExtent(accepted, output.getCatalog()).equals(output.getBaseSnapshot())
                || !org.pangrova.common.crypto.Sha256Digests.equalSha256(
                        accepted.exactRevisionScopeSha256(), source.revisionScopeSha256())) {
            throw new IllegalArgumentException("Original typed Blob input differs from its accepted parent route");
        }
        OriginalArrowInputTaskPlan.requireUnissuedAllocation(output);
        if (allocation.hasRetainedMedia()) {
            var media = allocation.getRetainedMedia();
            if (!media.getExecutionId().equals(executionId)) {
                throw new IllegalArgumentException("Original typed retained media differs from its task owner");
            }
            org.pangrova.protocol.catalog.NativeLanceBlobCodec.requireOriginalInput(media, output);
        }
        if (allocation.hasRetainedFile()) {
            org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.requireRetainedFile(
                    output, executionId, tenant);
        }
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
