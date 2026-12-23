package org.pangrova.filesystem.oss.blob;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import javax.net.ssl.SSLContext;

import com.aliyun.sdk.service.oss2.OSSClient;
import com.aliyun.sdk.service.oss2.OperationOptions;
import com.aliyun.sdk.service.oss2.credentials.CredentialsProvider;
import com.aliyun.sdk.service.oss2.credentials.EnvironmentVariableCredentialsProvider;
import com.aliyun.sdk.service.oss2.exceptions.ServiceException;
import com.aliyun.sdk.service.oss2.models.GetBucketVersioningRequest;
import com.aliyun.sdk.service.oss2.models.GetObjectRequest;
import com.aliyun.sdk.service.oss2.models.HeadObjectRequest;
import com.aliyun.sdk.service.oss2.models.PutObjectRequest;
import com.aliyun.sdk.service.oss2.transport.BinaryData;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.BlobStorage;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;
import org.pangrova.filesystem.api.object.ExactUploadStream;
import org.pangrova.filesystem.oss.client.OssSdkClients;
import org.pangrova.filesystem.oss.client.OssStorageSettings;

/** Alibaba OSS publication in a dedicated, never-versioned bucket; not a COPY managed/source adapter. */
public final class OssBlobStorage implements BlobStorage {
    private static final int BUFFER_SIZE = 8192;
    private static final int CONFLICT_STATUS = 409;
    private static final OperationOptions ONCE = OperationOptions.newBuilder().retryMaxAttempts(1).build();
    private final OSSClient client;
    private final OssStorageSettings settings;

    /** Uses official OSS environment credentials and verified HTTPS with bounded socket/pool waits. */
    public OssBlobStorage(OssStorageSettings settings) {
        this(settings, new EnvironmentVariableCredentialsProvider(), null);
    }

    /** Uses caller-supplied credentials/trust while owning the exact bounded, cancellable SDK transport. */
    public OssBlobStorage(OssStorageSettings settings, CredentialsProvider credentials, SSLContext tlsContext) {
        this.settings = Objects.requireNonNull(settings, "settings");
        Objects.requireNonNull(credentials, "credentials");
        var initial = credentials.getCredentials();
        if (initial == null || !initial.hasKeys()) throw new IllegalArgumentException("OSS credentials are required");
        this.client = OssSdkClients.open(settings, credentials, tlsContext);
    }

    @Override
    public void publish(BlobObjectId object, Path stagedContent) throws IOException {
        Objects.requireNonNull(object, "object");
        var plan = OssBlobPartPlan.forLength(object.size());
        try (var draft = OssPublicationDraft.copy(object, stagedContent, plan)) {
            requireNeverVersionedBucket(client, settings.bucket());
            boolean existing = plan.multipart()
                    ? new OssBlobMultipartPublication(client, settings)
                            .publish(key(object), metadata(object), draft, plan)
                    : publishSingle(object, draft);
            var head = client.headObject(HeadObjectRequest.newBuilder()
                    .bucket(settings.bucket()).key(key(object)).build(), ONCE);
            verify(object, head.contentLength(), head.metadata(), head.serverSideEncryption(),
                    head.serverSideEncryptionKeyId(), head.versionId());
            if (existing) {
                try (var input = open(object)) {
                    byte[] buffer = new byte[BUFFER_SIZE];
                    while (input.read(buffer) != -1) { /* Validate the actual concurrent winner. */ }
                }
            }
        } catch (RuntimeException failure) {
            throw new IOException("OSS blob publication failed", failure);
        }
    }

    private boolean publishSingle(BlobObjectId object, OssPublicationDraft draft) throws IOException {
        try (var input = Files.newInputStream(draft.path())) {
            var exact = new ExactUploadStream(input, object.size());
            var request = PutObjectRequest.newBuilder().bucket(settings.bucket()).key(key(object))
                    .forbidOverwrite(true).contentType("application/octet-stream")
                    .contentMd5(draft.partChecksums().get(0)).metadata(metadata(object))
                    .serverSideEncryption(settings.encryption().algorithm())
                    .body(BinaryData.fromStream(exact, object.size()));
            if (!settings.encryption().kmsKeyId().isEmpty()) {
                request.serverSideEncryptionKeyId(settings.encryption().kmsKeyId());
            }
            try {
                var result = client.putObject(request.build(), ONCE);
                exact.requireConsumed();
                requireUnversionedObject(result.versionId());
                return false;
            } catch (RuntimeException failure) {
                if (existingObjectConflict(failure)) return true;
                throw failure;
            }
        }
    }

    static boolean existingObjectConflict(RuntimeException failure) {
        ServiceException service = ServiceException.asCause(failure);
        return service != null && service.statusCode() == CONFLICT_STATUS
                && "FileAlreadyExists".equals(service.errorCode());
    }

    @Override
    public InputStream open(BlobObjectId object) throws IOException {
        return openCancellable(object, ignored -> {});
    }

    @Override
    public InputStream openCancellable(BlobObjectId object, Consumer<Runnable> openingAbort) throws IOException {
        Objects.requireNonNull(object, "object");
        try {
            var result = OssSdkClients.withOpeningReadAbort(openingAbort, () -> client.getObject(
                    GetObjectRequest.newBuilder().bucket(settings.bucket()).key(key(object)).build(), ONCE));
            try {
                verify(object, result.contentLength(), result.metadata(), result.serverSideEncryption(),
                        result.serverSideEncryptionKeyId(), result.versionId());
                return ExactObjectReadStream.verifyingSha256(result.body(), result::abort, object.size(),
                        object.checksum());
            } catch (IOException | RuntimeException | Error failure) {
                try {
                    result.abort();
                } catch (RuntimeException | Error cleanup) {
                    if (cleanup != failure) failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        } catch (RuntimeException failure) {
            throw new IOException("OSS blob read failed", failure);
        }
    }

    static void requireNeverVersionedBucket(OSSClient client, String bucket) throws IOException {
        var result = client.getBucketVersioning(GetBucketVersioningRequest.newBuilder()
                .bucket(bucket).build(), ONCE);
        // OSS ignores forbid-overwrite when versioning is enabled OR suspended.
        if (result.versioningConfiguration() == null || result.versioningConfiguration().status() != null) {
            throw new IOException("OSS publication requires a never-versioned bucket");
        }
    }

    private void verify(BlobObjectId object, Long length, Map<String, String> metadata,
                        String encryption, String kmsKey, String version) throws IOException {
        requireUnversionedObject(version);
        if (!Objects.equals(length, object.size())
                || !object.checksum().equals(metadata.get("sha256"))
                || !Long.toString(object.size()).equals(metadata.get("size"))) {
            throw new IOException("OSS object metadata does not match its size/SHA-256");
        }
        if (!settings.encryption().algorithm().equals(encryption)
                || !settings.encryption().kmsKeyId().equals(kmsKey == null ? "" : kmsKey)) {
            throw new IOException("OSS object does not match the required server-side encryption");
        }
    }

    static void requireUnversionedObject(String version) throws IOException {
        if (version != null) throw new IOException("OSS object unexpectedly has a version id");
    }

    private static Map<String, String> metadata(BlobObjectId object) {
        return Map.of("sha256", object.checksum(), "size", Long.toString(object.size()));
    }

    private String key(BlobObjectId object) {
        return (settings.prefix().isEmpty() ? "" : settings.prefix() + "/")
                + object.tenantScope() + "/" + object.checksum() + ".blob";
    }

    @Override
    public void close() throws IOException {
        try {
            client.close();
        } catch (Exception failure) {
            throw new IOException("OSS client close failed", failure);
        }
    }
}
