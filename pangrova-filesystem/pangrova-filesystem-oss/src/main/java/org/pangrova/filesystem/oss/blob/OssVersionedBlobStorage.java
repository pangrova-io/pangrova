package org.pangrova.filesystem.oss.blob;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import javax.net.ssl.SSLContext;

import com.aliyun.sdk.service.oss2.OSSClient;
import com.aliyun.sdk.service.oss2.OperationOptions;
import com.aliyun.sdk.service.oss2.credentials.CredentialsProvider;
import com.aliyun.sdk.service.oss2.exceptions.ServiceException;
import com.aliyun.sdk.service.oss2.models.DeleteObjectRequest;
import com.aliyun.sdk.service.oss2.models.GetBucketVersioningRequest;
import com.aliyun.sdk.service.oss2.models.GetObjectRequest;
import com.aliyun.sdk.service.oss2.models.PutObjectRequest;
import com.aliyun.sdk.service.oss2.transport.BinaryData;
import org.pangrova.filesystem.api.blob.BlobInputStream;
import org.pangrova.filesystem.api.blob.BlobObjectId;

/**
 * Exact-version OSS primitives for a version-enabled bucket. The owner must persist an acknowledged
 * receipt and resolve retention roots before reclaiming; this class is not an authorization or GC authority.
 * An ambiguous publication is intentionally not retried or cleaned up by path.
 */
public final class OssVersionedBlobStorage implements AutoCloseable {
    private static final long MAX_PUT_BYTES = 5L * 1024 * 1024 * 1024;
    private static final int NOT_FOUND_STATUS = 404;
    private static final int BUFFER_SIZE = 8192;
    private static final OperationOptions ONCE = OperationOptions.newBuilder().retryMaxAttempts(1).build();
    private final OSSClient client;
    private final OssBlobStorage.Settings settings;
    private final Scope scope;

    /** Owns a scoped SDK client and its bounded, explicitly trusted transport. */
    public OssVersionedBlobStorage(OssBlobStorage.Settings settings, CredentialsProvider credentials,
                                   SSLContext tlsContext) {
        this.settings = Objects.requireNonNull(settings, "settings");
        var initial = Objects.requireNonNull(credentials, "credentials").getCredentials();
        if (initial == null || !initial.hasKeys()) throw new IllegalArgumentException("OSS credentials are required");
        this.scope = new Scope(settings.endpoint(), settings.region(), settings.bucket(), settings.prefix());
        this.client = OssBlobStorage.buildClient(settings, credentials, tlsContext);
    }

    /** Writes privately staged bytes and acknowledges only a fully verified, immutable provider version. */
    public Receipt publish(BlobObjectId object, Path stagedContent) throws IOException {
        Objects.requireNonNull(object, "object");
        if (object.size() > MAX_PUT_BYTES) throw new IOException("OSS single-object publication exceeds 5 GiB");
        try (var draft = OssPublicationDraft.copy(object, stagedContent)) {
            var status = client.getBucketVersioning(GetBucketVersioningRequest.newBuilder()
                    .bucket(settings.bucket()).build(), ONCE);
            if (status.versioningConfiguration() == null
                    || !"Enabled".equals(status.versioningConfiguration().status())) {
                throw new IOException("Exact OSS publication requires enabled bucket versioning");
            }
            try (var input = Files.newInputStream(draft.path())) {
                var request = PutObjectRequest.newBuilder().bucket(settings.bucket()).key(key(object))
                        .contentType("application/octet-stream").contentMd5(draft.contentMd5())
                        .metadata(Map.of("sha256", object.checksum(), "size", Long.toString(object.size())))
                        .serverSideEncryption(settings.encryption().algorithm())
                        .body(BinaryData.fromStream(input, object.size()));
                if (!settings.encryption().kmsKeyId().isEmpty()) {
                    request.serverSideEncryptionKeyId(settings.encryption().kmsKeyId());
                }
                var result = client.putObject(request.build(), ONCE);
                if (!realVersion(result.versionId())) {
                    throw new IOException("OSS publication returned no immutable version; retain for reconciliation");
                }
                var receipt = new Receipt(scope, object, result.versionId());
                verifyBytes(receipt);
                return receipt;
            }
        } catch (RuntimeException failure) {
            throw new IOException("Exact OSS publication is unacknowledged", failure);
        }
    }

    /** Reads the acknowledged version, never the current key alias. Complete consumption proves SHA-256. */
    public InputStream open(Receipt receipt) throws IOException {
        requireScope(receipt);
        try {
            return openExact(receipt);
        } catch (RuntimeException failure) {
            throw new IOException("Exact OSS read failed", failure);
        }
    }

    private InputStream openExact(Receipt receipt) throws IOException {
        var result = client.getObject(GetObjectRequest.newBuilder().bucket(settings.bucket())
                .key(key(receipt.object())).versionId(receipt.versionId()).build(), ONCE);
        var body = new BlobInputStream(Objects.requireNonNull(result.body(), "OSS response body"), result::abort);
        try {
            BlobObjectId object = receipt.object();
            if (!receipt.versionId().equals(result.versionId()) || Boolean.TRUE.equals(result.deleteMarker())
                    || !Objects.equals(result.contentLength(), object.size())
                    || !object.checksum().equals(result.metadata().get("sha256"))
                    || !Long.toString(object.size()).equals(result.metadata().get("size"))
                    || !settings.encryption().algorithm().equals(result.serverSideEncryption())
                    || !settings.encryption().kmsKeyId().equals(
                            result.serverSideEncryptionKeyId() == null ? "" : result.serverSideEncryptionKeyId())) {
                throw new IOException("OSS response does not prove the acknowledged immutable object");
            }
            return new OssContentStream(body, object);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                body.abort();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /**
     * After the caller has proved no retention roots, verify bytes and delete only this exact version.
     * An ambiguous delete or absent-version error other than an explicit NoSuchVersion remains unacknowledged.
     */
    public void reclaim(Receipt receipt) throws IOException {
        requireScope(receipt);
        try {
            verifyBytes(receipt);
        } catch (RuntimeException failure) {
            var service = ServiceException.asCause(failure);
            if (service != null && service.statusCode() == NOT_FOUND_STATUS
                    && "NoSuchVersion".equals(service.errorCode())) {
                return;
            }
            throw new IOException("Exact OSS reclaim could not verify version", failure);
        }
        try {
            var result = client.deleteObject(DeleteObjectRequest.newBuilder().bucket(settings.bucket())
                    .key(key(receipt.object())).versionId(receipt.versionId()).build(), ONCE);
            if (!receipt.versionId().equals(result.versionId()) || Boolean.TRUE.equals(result.deleteMarker())) {
                throw new IOException("OSS exact delete did not acknowledge the requested data version");
            }
        } catch (RuntimeException failure) {
            throw new IOException("Exact OSS reclaim is unacknowledged", failure);
        }
    }

    private void verifyBytes(Receipt receipt) throws IOException {
        try (var input = openExact(receipt)) {
            byte[] buffer = new byte[BUFFER_SIZE];
            while (input.read(buffer) != -1) { /* Stream and validate the exact generation. */ }
        }
    }

    private String key(BlobObjectId object) {
        return (settings.prefix().isEmpty() ? "" : settings.prefix() + "/")
                + object.tenantScope() + "/" + object.checksum() + ".blob";
    }

    private void requireScope(Receipt receipt) {
        if (!scope.equals(Objects.requireNonNull(receipt, "receipt").scope())) {
            throw new IllegalArgumentException("OSS receipt belongs to a different storage scope");
        }
    }

    private static boolean realVersion(String version) {
        return version != null && !version.isBlank() && !"null".equals(version);
    }

    @Override
    public void close() throws IOException {
        try {
            client.close();
        } catch (Exception failure) {
            throw new IOException("OSS client close failed", failure);
        }
    }

    /** Storage domain identity; not credentials or authorization. */
    public record Scope(URI endpoint, String region, String bucket, String prefix) {
        public Scope {
            Objects.requireNonNull(endpoint, "endpoint");
            Objects.requireNonNull(region, "region");
            Objects.requireNonNull(bucket, "bucket");
            Objects.requireNonNull(prefix, "prefix");
        }
    }

    /** Exact immutable object identity; legacy null-version and ETag-only identities are never valid. */
    public record Receipt(Scope scope, BlobObjectId object, String versionId) {
        public Receipt {
            Objects.requireNonNull(scope, "scope");
            Objects.requireNonNull(object, "object");
            if (!realVersion(versionId)) throw new IllegalArgumentException("Real OSS version id required");
        }
    }
}
