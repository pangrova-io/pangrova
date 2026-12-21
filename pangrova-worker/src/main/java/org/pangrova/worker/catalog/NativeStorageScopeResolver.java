package org.pangrova.worker.catalog;

import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.S3ExecutionSettings;
import org.pangrova.protocol.v2.OssExecutionSettings;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.Map;

/**
 * Resolves the JNI storage scope from an authorized catalog deployment and validates
 * that dataset locations belong to that warehouse. Does not grant provider capabilities.
 */
final class NativeStorageScopeResolver {
    private static final int MAX_PROPERTY_LENGTH = 4096;
    private static final int MAX_URI_LENGTH = 8192;

    private NativeStorageScopeResolver() {}

    /** Match only the immutable remote route. A second operation cannot inherit a role from the first. */
    static boolean isUnqualifiedRoute(ObjectStoreExecutionBinding storage) {
        if (storage.hasS3() == storage.hasOss()) return false;
        var plain = ObjectStoreExecutionBinding.newBuilder().setCatalog(storage.getCatalog())
                .setWarehouseUri(storage.getWarehouseUri()).setTenantId(storage.getTenantId());
        if (storage.hasOss()) plain.setOss(storage.getOss());
        else plain.setS3(storage.getS3());
        return storage.equals(plain.build());
    }

    static ObjectStoreExecutionBinding create(CatalogExecutionBinding catalog, String tenant,
            Map<String, String> resolved) {
        String warehouse = required(resolved, "warehouse");
        URI uri = normalized(warehouse);
        if ("oss".equals(uri.getScheme())) {
            throw new IllegalArgumentException("Native OSS storage execution is not qualified for generic leases");
        }
        var binding = ObjectStoreExecutionBinding.newBuilder().setCatalog(catalog).setTenantId(tenant)
                .setWarehouseUri(warehouse);
        if ("s3".equals(uri.getScheme())) binding.setS3(s3(resolved));
        else if (uri.getScheme() != null && !"file".equals(uri.getScheme())) {
            throw new IllegalArgumentException("Native dataset warehouse scheme is unsupported");
        }
        return binding.build();
    }

    /** Projects the catalog route only. Each OSS operation still requires its own qualified authority. */
    static ObjectStoreExecutionBinding createOssCandidate(CatalogExecutionBinding catalog, String tenant,
            Map<String, String> resolved) {
        String warehouse = required(resolved, "warehouse");
        if (!"oss".equals(normalized(warehouse).getScheme())) {
            throw new IllegalArgumentException("OSS candidate requires an oss:// warehouse");
        }
        CatalogStorageRoutingContract.requireOssRouting(resolved);
        String prefix = "native.storage.oss.";
        String token = resolved.getOrDefault(prefix + "security-token", "");
        if (token.length() > MAX_PROPERTY_LENGTH) {
            throw new IllegalArgumentException("Oversized Native OSS security token");
        }
        var oss = OssExecutionSettings.newBuilder()
                .setEndpoint(required(resolved, prefix + "endpoint"))
                .setRegion(required(resolved, prefix + "region"))
                .setPathStyleAccess(bool(resolved, prefix + "path-style-access"))
                .setTlsEnabled(bool(resolved, prefix + "tls-enabled"))
                .setAccessKey(required(resolved, prefix + "access-key"))
                .setSecretKey(required(resolved, prefix + "secret-key"))
                .setSecurityToken(token);
        if (resolved.containsKey(prefix + StorageAddressingMode.OPTION)) {
            oss.setAddressingMode(CatalogStorageRoutingContract.wireAddressing(
                    CatalogStorageRoutingContract.ossAddressing(resolved)));
        }
        return ObjectStoreExecutionBinding.newBuilder().setCatalog(catalog).setTenantId(tenant)
                .setWarehouseUri(warehouse).setOss(oss).build();
    }

    /** Reopens only the original signed maintenance source. No task or output grant is created here. */
    static ObjectStoreExecutionBinding ordinaryMaintenance(CatalogExecutionBinding catalog, String tenant,
            String datasetUri, WorkerCatalogRegistry.ResolvedDeclaration selected) {
        var provider = org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(datasetUri);
        return provider == org.pangrova.common.enums.StorageType.OSS
                ? ordinaryOssWrite(catalog, tenant, datasetUri, selected.declaration().properties(),
                        selected.resolved())
                : create(catalog, tenant, selected.resolved());
    }

    /** Resolve only the explicitly issued original ordinary output through the installed provider. */
    static ObjectStoreExecutionBinding ordinaryWrite(CatalogExecutionBinding catalog, String tenant,
            String datasetUri, Map<String, String> raw, Map<String, String> resolved) {
        var provider = org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(datasetUri);
        if (provider == org.pangrova.common.enums.StorageType.S3) {
            CatalogStorageRoutingContract.requireS3Routing(raw);
            CatalogStorageRoutingContract.validateResolved(catalog.getConnectorProvider(), raw, resolved);
            var storage = create(catalog, tenant, resolved);
            requireLocation(storage, datasetUri);
            return storage;
        }
        return ordinaryOssWrite(catalog, tenant, datasetUri, raw, resolved);
    }

    /** Only an authenticated original CREATE may project this scoped lease from its sealed catalog revision. */
    static ObjectStoreExecutionBinding ordinaryOssWrite(CatalogExecutionBinding catalog, String tenant,
            String datasetUri, Map<String, String> raw, Map<String, String> resolved) {
        var options = CatalogStorageRoutingContract.ordinaryOssWriteOptions(raw);
        CatalogStorageRoutingContract.validateResolved(catalog.getConnectorProvider(), raw, resolved);
        if (!options.equals(CatalogStorageRoutingContract.ordinaryOssWriteOptions(resolved))) {
            throw new IllegalArgumentException("Resolved OSS encryption differs from its sealed catalog");
        }
        var storage = createOssCandidate(catalog, tenant, resolved);
        requireLocation(storage, datasetUri);
        var oss = storage.getOss();
        var route = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                org.pangrova.common.enums.StorageType.OSS, datasetUri, oss.getEndpoint(), oss.getRegion(),
                Map.of(), options);
        var mode = org.pangrova.protocol.v2.OrdinaryOssWritePolicy.ServerSideEncryption.valueOf(
                options.get("sse-type"));
        return storage.toBuilder().setOrdinaryOssWritePolicy(org.pangrova.protocol.v2.OrdinaryOssWritePolicy
                .newBuilder().setServerSideEncryption(mode).setKmsKeyId(options.get("sse-kms-key-id"))
                .setScopeSha256(com.google.protobuf.ByteString.copyFrom(
                        java.util.HexFormat.of().parseHex(route.revisionScopeSha256())))).build();
    }

    /** The original accepted source read projects its own local OSS scope, never an ordinary write binding. */
    static ObjectStoreExecutionBinding originalOssBlobRead(CatalogExecutionBinding catalog, String tenant,
            String datasetUri, com.google.protobuf.ByteString acceptedScope,
            com.google.protobuf.ByteString requestSha256, Map<String, String> raw, Map<String, String> resolved) {
        var route = originalOssReadRoute(catalog, tenant, datasetUri, acceptedScope, requestSha256, raw, resolved);
        return route.storage().toBuilder().setQualifiedLanceOssBlobRead(
                org.pangrova.protocol.v2.QualifiedLanceOssBlobRead
                .newBuilder().setServerSideEncryption(route.encryption()).setKmsKeyId(route.kmsKeyId())
                .setScopeSha256(acceptedScope).setRequestSha256(requestSha256)).build();
    }

    /** Materialize only an already admitted original read scope; never project an OSS writer or Blob role. */
    static ObjectStoreExecutionBinding originalOssSelectedRead(CatalogExecutionBinding catalog, String tenant,
            String datasetUri, com.google.protobuf.ByteString acceptedScope, com.google.protobuf.ByteString digest,
            boolean metadataRequest, Map<String, String> raw, Map<String, String> resolved) {
        var route = originalOssReadRoute(catalog, tenant, datasetUri, acceptedScope, digest, raw, resolved);
        var owner = org.pangrova.protocol.v2.QualifiedLanceOssSelectedRead.newBuilder()
                .setScopeSha256(acceptedScope).setServerSideEncryption(route.encryption())
                .setKmsKeyId(route.kmsKeyId());
        if (metadataRequest) owner.setMetadataRequestSha256(digest);
        else owner.setTaskSha256(digest);
        return route.storage().toBuilder().setQualifiedLanceOssSelectedRead(owner).build();
    }

    /** The signed scalar reader derives its own scope without projecting an ordinary selected-read role. */
    static ObjectStoreExecutionBinding originalOssScalarRead(org.pangrova.protocol.v2.AcceptedSourceSnapshotRef source,
            org.pangrova.protocol.v2.QualifiedLanceScalarRead proof, Map<String, String> raw,
            Map<String, String> resolved) {
        boolean planning = !proof.getMetadataRequestSha256().isEmpty();
        if (proof.getExactContributors() != 1 || proof.getExactResidual() || !proof.getScopeSha256().isEmpty()
                || !proof.getKmsKeyId().isEmpty() || proof.getServerSideEncryptionValue() != 0
                || !proof.getUnknownFields().asMap().isEmpty()
                || (planning && (!proof.getTaskSha256().isEmpty() || !proof.getSelectionSha256().isEmpty()))
                || (!planning && proof.getSelectionSha256().size() != 32)
                || !"true".equals(raw.get("native.storage.oss.tls-enabled"))) {
            throw new IllegalArgumentException("OSS scalar read requires its unprojected single-segment proof");
        }
        var route = originalOssReadRoute(source.getCatalog(), source.getTenantId(), source.getDatasetUri(),
                source.getExactRevisionScopeSha256(),
                planning ? proof.getMetadataRequestSha256() : proof.getTaskSha256(),
                raw, resolved);
        return route.storage().toBuilder().setQualifiedLanceScalarRead(proof.toBuilder()
                .setScopeSha256(source.getExactRevisionScopeSha256()).setServerSideEncryption(route.encryption())
                .setKmsKeyId(route.kmsKeyId())).build();
    }

    /** Project the independently admitted public result's original OSS scope without lending a writer. */
    static ObjectStoreExecutionBinding retainedOssBlobResult(CatalogExecutionBinding catalog, String tenant,
            String datasetUri, org.pangrova.protocol.v2.QualifiedLanceRetainedBlobResult proof,
            String enrolledWorkerId, Map<String, String> raw, Map<String, String> resolved) {
        if (enrolledWorkerId == null || !enrolledWorkerId.matches("[A-Za-z0-9._-]{1,128}")
                || proof.hasOssReadScope() || !proof.getUnknownFields().asMap().isEmpty()
                || proof.getTaskSha256().size() != 32 || proof.getDatasetManifestSha256().size() != 32) {
            throw new IllegalArgumentException("OSS retained Blob result requires the original unprojected proof");
        }
        var route = originalOssReadRoute(catalog, tenant, datasetUri, proof.getExactRevisionScopeSha256(),
                proof.getDetailSha256(), raw, resolved);
        var scope = org.pangrova.protocol.v2.QualifiedLanceRetainedBlobResult.OssReadScope.newBuilder()
                .setServerSideEncryption(route.encryption()).setKmsKeyId(route.kmsKeyId())
                .setEnrolledWorkerId(enrolledWorkerId);
        return route.storage().toBuilder()
                .setQualifiedLanceRetainedBlobResult(proof.toBuilder().setOssReadScope(scope)).build();
    }

    private record OriginalOssReadRoute(ObjectStoreExecutionBinding storage,
            org.pangrova.protocol.v2.OrdinaryOssWritePolicy.ServerSideEncryption encryption, String kmsKeyId) {}

    private static OriginalOssReadRoute originalOssReadRoute(CatalogExecutionBinding catalog, String tenant,
            String datasetUri, com.google.protobuf.ByteString acceptedScope, com.google.protobuf.ByteString digest,
            Map<String, String> raw, Map<String, String> resolved) {
        var options = CatalogStorageRoutingContract.originalOssEncryptionOptions(raw);
        CatalogStorageRoutingContract.validateResolved(catalog.getConnectorProvider(), raw, resolved);
        if (!options.equals(CatalogStorageRoutingContract.originalOssEncryptionOptions(resolved))
                || acceptedScope.size() != 32 || digest.size() != 32) {
            throw new IllegalArgumentException("Original retained OSS catalog scope differs from its declaration");
        }
        var storage = createOssCandidate(catalog, tenant, resolved);
        requireLocation(storage, datasetUri);
        var oss = storage.getOss();
        var route = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                org.pangrova.common.enums.StorageType.OSS, datasetUri, oss.getEndpoint(), oss.getRegion(),
                Map.of(), options);
        if (!java.security.MessageDigest.isEqual(acceptedScope.toByteArray(),
                java.util.HexFormat.of().parseHex(route.revisionScopeSha256()))) {
            throw new IllegalArgumentException("Original retained OSS read differs from its accepted exact scope");
        }
        return new OriginalOssReadRoute(storage,
                org.pangrova.protocol.v2.OrdinaryOssWritePolicy.ServerSideEncryption.valueOf(options.get("sse-type")),
                options.get("sse-kms-key-id"));
    }

    /** Project the original private Blob CREATE from its own live catalog declaration. */
    static ObjectStoreExecutionBinding originalOssBlobWrite(CatalogExecutionBinding catalog, String tenant,
            String datasetUri, com.google.protobuf.ByteString ownerSha256,
            org.pangrova.protocol.v2.QualifiedLanceOssBlobWrite.OwnerRole role,
            Map<String, String> raw, Map<String, String> resolved) {
        var options = CatalogStorageRoutingContract.originalOssEncryptionOptions(raw);
        CatalogStorageRoutingContract.validateResolved(catalog.getConnectorProvider(), raw, resolved);
        if (!options.equals(CatalogStorageRoutingContract.originalOssEncryptionOptions(resolved))
                || !datasetUri.startsWith("oss://") || ownerSha256.size() != 32
                || role == org.pangrova.protocol.v2.QualifiedLanceOssBlobWrite.OwnerRole.OWNER_ROLE_UNSPECIFIED
                || role == org.pangrova.protocol.v2.QualifiedLanceOssBlobWrite.OwnerRole.UNRECOGNIZED) {
            throw new IllegalArgumentException("Original OSS Blob output scope differs from its declaration");
        }
        var storage = createOssCandidate(catalog, tenant, resolved);
        requireLocation(storage, datasetUri);
        var oss = storage.getOss();
        var route = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                org.pangrova.common.enums.StorageType.OSS, datasetUri, oss.getEndpoint(), oss.getRegion(),
                Map.of(), options);
        var mode = org.pangrova.protocol.v2.OrdinaryOssWritePolicy.ServerSideEncryption.valueOf(
                options.get("sse-type"));
        return storage.toBuilder().setQualifiedLanceOssBlobWrite(org.pangrova.protocol.v2.QualifiedLanceOssBlobWrite
                .newBuilder().setServerSideEncryption(mode).setKmsKeyId(options.get("sse-kms-key-id"))
                .setScopeSha256(com.google.protobuf.ByteString.copyFrom(
                        java.util.HexFormat.of().parseHex(route.revisionScopeSha256())))
                .setRequestSha256(ownerSha256).setOwnerRole(role)).build();
    }

    private static S3ExecutionSettings s3(Map<String, String> values) {
        String endpoint = required(values, "native.storage.s3.endpoint");
        URI uri = URI.create(endpoint);
        boolean tls = bool(values, "native.storage.s3.tls-enabled");
        if (uri.getHost() == null || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null
                || !(tls ? "https" : "http").equals(uri.getScheme())) {
            throw new IllegalArgumentException("Native S3 endpoint and TLS settings are inconsistent");
        }
        return S3ExecutionSettings.newBuilder().setEndpoint(endpoint)
                .setRegion(required(values, "native.storage.s3.region"))
                .setPathStyleAccess(bool(values, "native.storage.s3.path-style-access"))
                .setTlsEnabled(tls).setAccessKey(required(values, "native.storage.s3.access-key"))
                .setSecretKey(required(values, "native.storage.s3.secret-key"))
                .setSecurityToken(values.getOrDefault("native.storage.s3.security-token", "")).build();
    }

    static void requireLocation(ObjectStoreExecutionBinding binding, String location) {
        URI warehouse = normalized(binding.getWarehouseUri());
        URI dataset = normalized(location);
        String scheme = storageScheme(warehouse);
        if (binding.hasS3() != "s3".equals(scheme) || binding.hasOss() != "oss".equals(scheme)) {
            throw new IllegalArgumentException("Native warehouse and provider settings disagree");
        }
        if (!java.util.Objects.equals(storageScheme(warehouse), storageScheme(dataset))
                || !java.util.Objects.equals(warehouse.getAuthority(), dataset.getAuthority())) {
            throw new SecurityException("Native dataset URI differs from its catalog warehouse");
        }
        Path root = Path.of(warehouse.getPath()).normalize();
        Path path = Path.of(dataset.getPath()).normalize();
        if (!path.startsWith(root) || path.equals(root)) {
            throw new SecurityException("Native dataset URI escapes its catalog warehouse");
        }
    }

    private static URI normalized(String value) {
        // SDK local locations are paths, so quotes/spaces are path characters,
        // not URI syntax. Construct without normalization to retain traversal checks.
        URI uri;
        try {
            uri = value.startsWith("/") ? new URI(null, null, value, null) : URI.create(value);
        } catch (URISyntaxException invalid) {
            throw new IllegalArgumentException("Invalid Native local storage path", invalid);
        }
        if (!uri.normalize().equals(uri) || uri.getQuery() != null || uri.getFragment() != null
                || uri.getUserInfo() != null || uri.getPath() == null || uri.getPath().contains("\\")) {
            throw new IllegalArgumentException("Native warehouse and dataset locations must be normalized");
        }
        requireAuthority(uri, value);
        return uri;
    }

    private static void requireAuthority(URI uri, String value) {
        requireSupportedUri(uri, value);
        if ("file".equals(uri.getScheme()) && !Path.of(uri.getPath()).isAbsolute()) {
            throw new IllegalArgumentException("Native file warehouse requires an absolute file URI");
        }
        if (uri.getScheme() == null && !Path.of(value).isAbsolute()) {
            throw new IllegalArgumentException("Native local warehouse must be absolute");
        }
        if (("s3".equals(uri.getScheme()) || "oss".equals(uri.getScheme()))
                && (uri.getHost() == null || uri.getPort() != -1)) {
            throw new IllegalArgumentException("Native object warehouse requires a bucket without a port");
        }
    }

    private static void requireSupportedUri(URI uri, String value) {
        requireDecodedPath(uri, value);
        if (uri.getScheme() != null && !"s3".equals(uri.getScheme())
                && !"file".equals(uri.getScheme()) && !"oss".equals(uri.getScheme())) {
            throw new IllegalArgumentException("Native storage URI scheme is unsupported");
        }
        if ("file".equals(uri.getScheme()) && uri.getAuthority() != null) {
            throw new IllegalArgumentException("Native file URI must have no remote authority");
        }
    }

    private static void requireDecodedPath(URI uri, String value) {
        String raw = uri.getRawPath();
        if (value.length() > MAX_URI_LENGTH || raw == null || encodedSeparator(raw)
                || !Path.of(uri.getPath()).normalize().toString().equals(uri.getPath())) {
            throw new IllegalArgumentException("Native storage URI is oversized or contains encoded traversal");
        }
    }

    private static String storageScheme(URI uri) {
        return uri.getScheme() == null ? "file" : uri.getScheme();
    }

    private static boolean encodedSeparator(String path) {
        String lower = path.toLowerCase(java.util.Locale.ROOT);
        return lower.contains("%2f") || lower.contains("%5c") || lower.contains("%00") || lower.contains("%25");
    }

    private static String required(Map<String, String> values, String key) {
        String value = values.get(key);
        if (value == null || value.isBlank() || value.length() > MAX_PROPERTY_LENGTH) {
            throw new IllegalArgumentException("Missing or oversized Native storage property: " + key);
        }
        return value;
    }
    private static boolean bool(Map<String, String> values, String key) {
        String value = required(values, key);
        if (!"true".equals(value) && !"false".equals(value)) {
            throw new IllegalArgumentException("Invalid boolean: " + key);
        }
        return Boolean.parseBoolean(value);
    }
}
