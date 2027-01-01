package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.TaskKind;

import java.util.HexFormat;
import java.util.Map;

/** Verifies a frozen non-secret scope against the already admitted local provider route before JNI. */
public final class WorkerStorageRevisionScope {
    private WorkerStorageRevisionScope() {}

    /** Verifies an admitted source reference against its local deployment and original storage scope. */
    public static void requireSourceSnapshot(AcceptedSourceSnapshotRef source,
            ObjectStoreExecutionBinding storage) {
        if (!source.hasCatalog() || !source.getCatalog().equals(storage.getCatalog())) {
            throw new SecurityException("Accepted source differs from its local storage deployment");
        }
        requireSource(source.getDatasetUri(), source.getExactRevisionScopeSha256(), storage);
    }

    static void requireOrdinaryMaintenanceSource(AcceptedSourceSnapshotRef source,
            ObjectStoreExecutionBinding storage) {
        if (!source.hasCatalog() || !source.getCatalog().equals(storage.getCatalog())
                || !source.getTenantId().equals(storage.getTenantId())
                || source.getExactRevisionScopeSha256().size() != 32
                || storage.hasQualifiedLanceOssBlobRead() || storage.hasQualifiedLanceOssBlobWrite()
                || storage.hasQualifiedLanceOssSelectedRead() || storage.hasQualifiedManagedOssParquetRead()
                || !ordinaryScope(source.getDatasetUri(), storage).equals(source.getExactRevisionScopeSha256())) {
            throw new SecurityException("Original Lance maintenance source differs from its admitted provider scope");
        }
    }

    /** Resolve an exact ordinary maintenance location only from the already admitted local provider. */
    public static ObjectLocation ordinaryMaintenanceLocation(AcceptedSourceSnapshotRef source,
            ObjectStoreExecutionBinding storage) {
        requireOrdinaryMaintenanceSource(source, storage);
        if (storage.hasS3()) {
            return sourceLocation(source.getDatasetUri(), source.getExactRevisionScopeSha256(), storage);
        }
        var settings = storage.getOss();
        var encryption = storage.getOrdinaryOssWritePolicy();
        var mode = CatalogStorageRoutingContract.ossAddressing(settings);
        Map<String, String> options = Map.of("path-style-access", Boolean.toString(mode.pathStyle()),
                StorageAddressingMode.OPTION, mode.literal(), "sse-type", encryption.getServerSideEncryption().name(),
                "sse-kms-key-id", encryption.getKmsKeyId());
        var route = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.OSS,
                source.getDatasetUri(), settings.getEndpoint(), settings.getRegion(),
                credentials(settings.getAccessKey(), settings.getSecretKey(), settings.getSecurityToken()), options);
        verify(source.getExactRevisionScopeSha256(), route);
        return route;
    }

    /** Verifies the original managed-source reservation scope before preparing its objects. */
    public static void requireSource(String datasetUri, ByteString scope, ObjectStoreExecutionBinding storage) {
        require(AcceptedSourceSnapshot.REVISION_PROFILE, datasetUri, scope, storage);
    }

    /**
     * Derive the nonsecret exact ordinary output scope from its already installed original local lease.
     * This does not establish a provider version, grant a read, or select an ordinary public route.
     */
    public static ByteString ordinaryScope(String datasetUri, ObjectStoreExecutionBinding storage) {
        var provider = org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(datasetUri);
        NativeStorageScopeResolver.requireLocation(storage, datasetUri);
        if (provider == StorageType.S3 && storage.hasS3() && !storage.hasOss()
                && !storage.hasOrdinaryOssWritePolicy()) {
            return ByteString.copyFrom(HexFormat.of().parseHex(
                    location(AcceptedSourceSnapshot.REVISION_PROFILE, datasetUri, storage, Map.of())
                            .revisionScopeSha256()));
        }
        if (provider == StorageType.OSS && storage.hasOss() && !storage.hasS3()
                && storage.hasOrdinaryOssWritePolicy()
                && storage.getOrdinaryOssWritePolicy().getScopeSha256().size() == 32) {
            return storage.getOrdinaryOssWritePolicy().getScopeSha256();
        }
        throw new IllegalArgumentException("Original ordinary output has no exact installed provider scope");
    }

    /** Legacy absent scopes remain historical; never invent immutable identity from a current provider. */
    public static void require(String profile, String rootUri, ByteString scope, ObjectStoreExecutionBinding storage) {
        if (scope.isEmpty()) return;
        requireQualifiedS3(scope, storage);
        verify(scope, location(profile, rootUri, storage, Map.of()));
    }

    /** Pure route comparison for the existing private ordered artifact qualification. */
    static void requireQualifiedTrainingArtifact(ArtifactStorageAuthority authority,
            ObjectStoreExecutionBinding storage) {
        ArtifactStorageAuthorityContract.validateQualifiedVersionedCandidate(authority);
        if (!ArtifactStorageAuthorityContract.isOssCandidate(authority)
                || !authority.getCatalog().equals(storage.getCatalog()) || !storage.hasOss()
                || !NativeStorageScopeResolver.isUnqualifiedRoute(storage) || storage.getTenantId().isBlank()) {
            throw new SecurityException("Qualified artifact scope differs from its admitted OSS deployment");
        }
        requireExactOssArtifactRoute(authority, storage);
    }

    /** Check only the route received from an independently admitted index task. */
    static void requireNativeIndexStorage(String tenant, ArtifactStorageAuthority authority,
            ObjectStoreExecutionBinding storage) {
        requireVersionedArtifactOutput(tenant, authority, storage);
    }

    /** Shared exact storage geometry only; not an enrollment or an operation-specific role. */
    static void requireVersionedArtifactOutput(String tenant, ArtifactStorageAuthority authority,
            ObjectStoreExecutionBinding storage) {
        var provider = ArtifactStorageAuthorityContract.qualifiedVersionProvider(authority)
                .orElseThrow(() -> new IllegalArgumentException("Artifact output requires a versioned provider"));
        if (tenant == null || tenant.isBlank() || !tenant.equals(storage.getTenantId())
                || !authority.getCatalog().equals(storage.getCatalog())
                || !NativeStorageScopeResolver.isUnqualifiedRoute(storage)
                || storage.hasS3() != (provider == StorageType.S3)
                || storage.hasOss() != (provider == StorageType.OSS)
                || authority.getExactRevisionScopeSha256().size() != 32) {
            throw new SecurityException("Artifact output scope differs from its admitted local storage");
        }
        NativeStorageScopeResolver.requireLocation(storage, authority.getRootUri());
        if (provider == StorageType.OSS) {
            requireExactOssArtifactRoute(authority, storage);
        } else {
            var s3 = storage.getS3();
            var route = sourceFileRoute(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                    authority.getRootUri(), StorageType.S3, s3.getEndpoint(), s3.getRegion(),
                    StorageAddressingMode.legacy(s3.getPathStyleAccess()), s3.getTlsEnabled(), Map.of());
            verify(authority.getExactRevisionScopeSha256(), route);
        }
    }

    private static void requireExactOssArtifactRoute(ArtifactStorageAuthority authority,
            ObjectStoreExecutionBinding storage) {
        var settings = storage.getOss();
        var route = sourceFileRoute(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                authority.getRootUri(), StorageType.OSS, settings.getEndpoint(), settings.getRegion(),
                CatalogStorageRoutingContract.ossAddressing(settings), settings.getTlsEnabled(), Map.of());
        verify(authority.getExactRevisionScopeSha256(), route);
    }

    /** Resolve only credentials from the already leased, admitted Worker-local deployment. */
    public static ObjectLocation sourceLocation(String datasetUri, ByteString scope,
            ObjectStoreExecutionBinding storage) {
        requireQualifiedS3(scope, storage);
        var settings = storage.getS3();
        var location = location(AcceptedSourceSnapshot.REVISION_PROFILE, datasetUri, storage,
                credentials(settings.getAccessKey(), settings.getSecretKey(), settings.getSecurityToken()));
        verify(scope, location);
        return location;
    }

    /** A source receipt does not grant access to a separate index namespace. */
    static void requireScalarHints(TaskKind kind, DataSplit split, ObjectStoreExecutionBinding storage) {
        if (!split.hasExactSourceRevision()) {
            for (var hint : split.getFileDetail().getIndexEvalHintsList()) {
                if (hint.hasOriginalRevision() || !hint.getIndexRootUri().isEmpty()
                        || org.pangrova.common.file.StorageObjectScope.remoteProvider(hint.getIndexFilePath())
                                .isPresent()) {
                    throw new SecurityException("A remote scalar index requires its original source binding");
                }
            }
            return;
        }
        boolean oss = ExactSourceReadContract.isManagedOssParquetRead(split);
        if (kind != TaskKind.TASK_KIND_READ || !split.getCatalog().equals(storage.getCatalog())
                || storage.hasOss() != oss || storage.hasS3() == oss
                || storage.hasQualifiedManagedOssParquetRead() != oss || storage.hasOrdinaryOssWritePolicy()) {
            throw new SecurityException("Scalar index requires the original read task and provider deployment");
        }
        ExactSourceReadContract.require(split);
        for (var hint : split.getFileDetail().getIndexEvalHintsList()) {
            NativeStorageScopeResolver.requireLocation(storage, hint.getIndexRootUri());
            var scope = hint.getOriginalRevision().getScopeSha256();
            var route = oss ? scalarOssRoute(split, storage, hint.getIndexRootUri())
                    : location("scalar-index", hint.getIndexRootUri(), storage, Map.of());
            verify(scope, route);
        }
    }

    private static ObjectLocation scalarOssRoute(DataSplit split, ObjectStoreExecutionBinding storage, String root) {
        var read = storage.getQualifiedManagedOssParquetRead();
        var settings = storage.getOss();
        boolean keyValid = switch (read.getServerSideEncryption()) {
            case AES256 -> read.getKmsKeyId().isEmpty();
            case KMS -> !read.getKmsKeyId().isBlank();
            default -> false;
        };
        if (!keyValid || !settings.getTlsEnabled() || read.getTaskSha256().size() != 32
                || !read.getScopeSha256().equals(split.getExactSourceRevision().getScopeSha256())) {
            throw new SecurityException("OSS scalar index differs from its original read scope");
        }
        var mode = CatalogStorageRoutingContract.ossAddressing(settings);
        var options = Map.of("path-style-access", Boolean.toString(mode.pathStyle()),
                StorageAddressingMode.OPTION, mode.literal(), "sse-type", read.getServerSideEncryption().name(),
                "sse-kms-key-id", read.getKmsKeyId());
        return ObjectLocation.forRoot("scalar-index", StorageType.OSS, root,
                settings.getEndpoint().replaceAll("/+$", ""), settings.getRegion(), Map.of(), options);
    }

    /** Private source-file qualification uses the same pure route, never a new provider client or latest HEAD. */
    static ObjectLocation sourceFileLocation(DataSplit split, ObjectStoreExecutionBinding storage) {
        var format = ConnectorFormat.fromConnectorId(split.getConnectorId());
        var publication = ExactSourceReadContract.publicationScope(split);
        // Publication metadata alone cannot add a reader to this private
        // ordinary-file cohort. Lance retains its separate partition reader.
        if (format != ConnectorFormat.ICEBERG
                && (format != ConnectorFormat.PAIMON || publication.isEmpty())) {
            throw new IllegalArgumentException("Paimon exact file requires its original retained publication route");
        }
        if (publication.isPresent()) {
            var scope = publication.orElseThrow();
            if (scope.format() != format) {
                throw new IllegalArgumentException("Exact publication requires its original table root");
            }
            NativeStorageScopeResolver.requireLocation(storage, scope.tableRoot());
            return sourceFileLocation(split, storage, scope.scopeProfile(), scope.tableRoot());
        }
        return sourceFileLocation(split, storage, ExactSourceReadContract.REVISION_PROFILE,
                storage.getWarehouseUri());
    }

    /** Private Paimon qualification; never infer an original storage root from a logical name or file path. */
    static ObjectLocation retainedPaimonFileLocation(DataSplit split, ObjectStoreExecutionBinding storage,
            PaimonRetainedFileRead retained) {
        var root = retained.publication().root();
        if (!retained.candidate().descriptor().equals(split) || !root.tenant().equals(storage.getTenantId())) {
            throw new SecurityException("Paimon file differs from its retained publication or tenant");
        }
        String tableRoot = root.scope().tableRoot();
        NativeStorageScopeResolver.requireLocation(storage, tableRoot);
        return sourceFileLocation(split, storage, ExactSourceReadContract.PAIMON_REVISION_PROFILE, tableRoot);
    }

    /** The MRD table metadata may be opened only on the exact already selected local table route. */
    public static ObjectLocation materializationReaderMetadata(DataSplit split, ObjectStoreExecutionBinding storage,
            org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt receipt) {
        var root = split.getIcebergExactTableRoot();
        var route = sourceFileLocation(split, storage, ExactSourceReadContract.ICEBERG_REVISION_PROFILE, root);
        var reference = receipt.revision();
        var scheme = reference.provider().name().toLowerCase(java.util.Locale.ROOT);
        org.pangrova.common.file.StorageObjectScope.object(scheme, root + "/metadata", receipt.uri());
        route.requireRevisionPath(reference.provider(), reference);
        if (!reference.matchesLocation(receipt.uri(), reference.sizeBytes())) {
            throw new SecurityException("Materialization metadata differs from its exact admitted provider revision");
        }
        return route;
    }

    /** Independently verify an empty table's actual immutable metadata. No invented source split. */
    public static ObjectLocation materializationEmptyMetadata(String root,ObjectStoreExecutionBinding storage,
            org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt receipt) {
        NativeStorageScopeResolver.requireLocation(storage,root);
        var route=location(ExactSourceReadContract.ICEBERG_REVISION_PROFILE,root,storage,Map.of());
        var ref=receipt.revision();
        var scheme=ref.provider().name().toLowerCase(java.util.Locale.ROOT);
        org.pangrova.common.file.StorageObjectScope.object(scheme,root+"/metadata",receipt.uri());
        route.requireRevisionPath(ref.provider(),ref);
        if (!ref.matchesLocation(receipt.uri(),ref.sizeBytes())) {
            throw new SecurityException("Empty materialization metadata changed exact provider version");
        }
        return route;
    }

    static ObjectLocation icebergEqualityFileLocation(DataSplit split, ObjectStoreExecutionBinding storage) {
        NativeStorageScopeResolver.requireLocation(storage, split.getIcebergExactTableRoot());
        return sourceFileLocation(split, storage, ExactSourceReadContract.ICEBERG_REVISION_PROFILE,
                split.getIcebergExactTableRoot(), ExactSourceReadContract.inspectIcebergEqualityCandidate(split));
    }

    static ObjectLocation icebergMixedFileLocation(DataSplit split, ObjectStoreExecutionBinding storage) {
        NativeStorageScopeResolver.requireLocation(storage, split.getIcebergExactTableRoot());
        return sourceFileLocation(split, storage, ExactSourceReadContract.ICEBERG_REVISION_PROFILE,
                split.getIcebergExactTableRoot(), ExactSourceReadContract.inspectIcebergMixedCandidate(split));
    }

    private static ObjectLocation sourceFileLocation(DataSplit split, ObjectStoreExecutionBinding storage,
            String profile, String root) {
        return sourceFileLocation(split, storage, profile, root, ExactSourceReadContract.require(split));
    }

    static void requireAcceptedManifest(DataSplit split, ObjectStoreExecutionBinding storage, String root) {
        var accepted = split.getFileDetail().getSystemTable().getPaimonAcceptedSnapshot();
        var revision = org.pangrova.protocol.storage.ObjectRevisionCodec.decode(accepted.getManifestRevision());
        sourceFileLocation(split, storage, ExactSourceReadContract.PAIMON_REVISION_PROFILE, root, revision);
    }

    private static ObjectLocation sourceFileLocation(DataSplit split, ObjectStoreExecutionBinding storage,
            String profile, String root, ExactObjectRevision revision) {
        if (!split.getCatalog().equals(storage.getCatalog()) || storage.getTenantId().isBlank()
                || storage.hasS3() == storage.hasOss() || !storage.getUnknownFields().asMap().isEmpty()) {
            throw new SecurityException("Exact source-file receipt differs from its admitted Worker deployment");
        }
        NativeStorageScopeResolver.requireLocation(storage, split.getOpaqueLocation());
        ObjectLocation route;
        if (revision.provider() == StorageType.S3 && storage.hasS3()) {
            var settings = storage.getS3();
            if (!settings.getUnknownFields().asMap().isEmpty()) throw unknownRoute();
            route = sourceFileRoute(profile, root, StorageType.S3, settings.getEndpoint(), settings.getRegion(),
                    StorageAddressingMode.legacy(settings.getPathStyleAccess()), settings.getTlsEnabled(),
                    credentials(settings.getAccessKey(), settings.getSecretKey(), settings.getSecurityToken()));
        } else if (revision.provider() == StorageType.OSS && storage.hasOss()) {
            var settings = storage.getOss();
            if (!settings.getUnknownFields().asMap().isEmpty()) throw unknownRoute();
            route = sourceFileRoute(profile, root, StorageType.OSS, settings.getEndpoint(), settings.getRegion(),
                    CatalogStorageRoutingContract.ossAddressing(settings), settings.getTlsEnabled(),
                    credentials(settings.getAccessKey(), settings.getSecretKey(), settings.getSecurityToken()));
        } else {
            throw new SecurityException("Exact source-file receipt cannot use another storage provider");
        }
        route.requireRevisionPath(revision.provider(), revision);
        return route;
    }

    private static SecurityException unknownRoute() {
        return new SecurityException("Exact source-file storage settings contain unknown routing fields");
    }

    private static ObjectLocation sourceFileRoute(String profile, String root, StorageType provider, String endpoint,
            String region, StorageAddressingMode mode, boolean tls, Map<String, String> credentials) {
        var origin = java.net.URI.create(endpoint);
        if (origin.getHost() == null || origin.getRawUserInfo() != null || origin.getRawQuery() != null
                || origin.getRawFragment() != null || !java.util.Set.of("", "/").contains(origin.getRawPath())
                || !(tls ? "https" : "http").equals(origin.getScheme()) || region.isBlank()) {
            throw new SecurityException("Exact source-file route requires explicit admitted endpoint and region");
        }
        mode.requireOrigin(origin);
        Map<String, String> options = mode == StorageAddressingMode.CNAME
                ? Map.of("path-style-access", "false", StorageAddressingMode.OPTION, mode.literal())
                : Map.of("path-style-access", Boolean.toString(mode.pathStyle()));
        return ObjectLocation.forRoot(profile, provider, root, endpoint, region, credentials, options);
    }

    private static Map<String, String> credentials(String accessKey, String secretKey, String token) {
        if (accessKey.isBlank() || secretKey.isBlank()) {
            throw new SecurityException("Exact revision requires the admitted Worker credentials");
        }
        var credentials = new java.util.HashMap<String, String>();
        credentials.put("access-key-id", accessKey);
        credentials.put("secret-access-key", secretKey);
        if (!token.isEmpty()) credentials.put("session-token", token);
        return credentials;
    }

    private static void requireQualifiedS3(ByteString scope, ObjectStoreExecutionBinding storage) {
        if (scope.size() != 32 || !storage.hasS3() || storage.hasOss()) {
            throw new SecurityException("Exact revision scope differs from its admitted storage provider");
        }
    }

    private static ObjectLocation location(String profile, String rootUri, ObjectStoreExecutionBinding storage,
            Map<String, String> credentials) {
        var settings = storage.getS3();
        return ObjectLocation.forRoot(profile, StorageType.S3, rootUri,
                settings.getEndpoint(), settings.getRegion(), credentials,
                Map.of("path-style-access", Boolean.toString(settings.getPathStyleAccess())));
    }

    private static void verify(ByteString scope, ObjectLocation location) {
        if (!Sha256Digests.equalSha256(location.revisionScopeSha256(), HexFormat.of().formatHex(scope.toByteArray()))) {
            throw new SecurityException("Exact revision scope differs from the actual admitted storage route");
        }
    }

    /** Reopen only the independently scoped issued original Blob input generation. */
    @org.pangrova.common.api.annotation.Internal
    public static void requireOriginalBlobInputScope(ArtifactStorageAuthority authority,
            ObjectStoreExecutionBinding storage) {
        ArtifactStorageAuthorityContract.validateQualifiedVersionedCandidate(authority);
        if (!ArtifactStorageAuthorityContract.isOssCandidate(authority)
                || !authority.getCatalog().equals(storage.getCatalog())
                || !storage.hasOss() || !storage.hasQualifiedLanceOssBlobWrite()
                || storage.hasOrdinaryOssWritePolicy() || storage.hasQualifiedLanceOssBlobRead()
                || storage.hasQualifiedManagedOssParquetRead()) {
            throw new IllegalArgumentException("Original OSS Blob input requires its separate authorized scope");
        }
        var oss = storage.getOss();
        var policy = storage.getQualifiedLanceOssBlobWrite();
        var addressing = org.pangrova.protocol.catalog.CatalogStorageRoutingContract.ossAddressing(oss);
        var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                ArtifactStorageAuthorityContract.REVISION_PROFILE, org.pangrova.common.enums.StorageType.OSS,
                authority.getRootUri(), oss.getEndpoint(), oss.getRegion(), java.util.Map.of(), java.util.Map.of(
                        "path-style-access", Boolean.toString(addressing.pathStyle()),
                        org.pangrova.common.enums.StorageAddressingMode.OPTION, addressing.literal(),
                        "sse-type", policy.getServerSideEncryption().name(), "sse-kms-key-id", policy.getKmsKeyId()));
        NativeStorageScopeResolver.requireLocation(storage, authority.getRootUri());
        if (!java.security.MessageDigest.isEqual(authority.getExactRevisionScopeSha256().toByteArray(),
                java.util.HexFormat.of().parseHex(location.revisionScopeSha256()))) {
            throw new IllegalArgumentException("Original OSS Blob input scope differs from its exact local route");
        }
    }

}
