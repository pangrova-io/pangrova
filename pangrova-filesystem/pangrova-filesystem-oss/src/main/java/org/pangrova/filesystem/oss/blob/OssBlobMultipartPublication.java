package org.pangrova.filesystem.oss.blob;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Map;

import com.aliyun.sdk.service.oss2.OSSClient;
import com.aliyun.sdk.service.oss2.OperationOptions;
import com.aliyun.sdk.service.oss2.models.CompleteMultipartUpload;
import com.aliyun.sdk.service.oss2.models.CompleteMultipartUploadRequest;
import com.aliyun.sdk.service.oss2.models.InitiateMultipartUploadRequest;
import com.aliyun.sdk.service.oss2.models.Part;
import com.aliyun.sdk.service.oss2.models.UploadPartRequest;
import com.aliyun.sdk.service.oss2.transport.BinaryData;
import org.pangrova.filesystem.api.object.ExactUploadStream;
import org.pangrova.filesystem.api.object.MultipartPartManifest;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.oss.client.OssStorageSettings;
import org.pangrova.filesystem.oss.transfer.OssMultipartAbort;
import org.pangrova.filesystem.oss.transfer.OssMultipartAcknowledgement;

/** Immutable, never-versioned content publication, using only the official SDK.
 * An acknowledged upload is joined and settled within its publication call. */
final class OssBlobMultipartPublication {
    private static final OperationOptions ONCE = OperationOptions.newBuilder().retryMaxAttempts(1).build();
    private final OSSClient client;
    private final OssStorageSettings settings;

    OssBlobMultipartPublication(OSSClient client, OssStorageSettings settings) {
        this.client = client;
        this.settings = settings;
    }

    /** Returns true only for a definitive existing-object conflict. The caller then verifies the winner. */
    boolean publish(String key, Map<String, String> metadata, OssPublicationDraft draft, OssBlobPartPlan plan)
            throws IOException {
        try (var input = Files.newInputStream(draft.path())) {
            String id;
            try {
                var request = InitiateMultipartUploadRequest.newBuilder()
                        .bucket(settings.bucket()).key(key).forbidOverwrite(true)
                        .contentType("application/octet-stream").metadata(metadata)
                        .serverSideEncryption(settings.encryption().algorithm());
                if (!settings.encryption().kmsKeyId().isEmpty()) {
                    request.serverSideEncryptionKeyId(settings.encryption().kmsKeyId());
                }
                id = OssMultipartAcknowledgement.uploadId(settings.bucket(), key,
                        client.initiateMultipartUpload(request.build(), ONCE));
            } catch (RuntimeException failure) {
                if (OssBlobStorage.existingObjectConflict(failure)) return true;
                throw failure;
            }
            try (var upload = new Upload(key, id)) {
                var acknowledged = new ArrayList<UploadedPart>(plan.partCount());
                for (int index = 0; index < plan.partCount(); index++) {
                    long size = plan.partLength(index);
                    int number = index + 1;
                    var window = new ExactUploadStream(input, size);
                    var result = client.uploadPart(UploadPartRequest.newBuilder()
                            .bucket(settings.bucket()).key(key).uploadId(id).partNumber((long) number)
                            .contentLength(size).contentMD5(draft.partChecksums().get(index))
                            .body(BinaryData.fromStream(window, size)).build(), ONCE);
                    window.requireConsumed();
                    acknowledged.add(new UploadedPart(number, OssMultipartAcknowledgement.partEtag(result), size));
                }
                var manifest = MultipartPartManifest.of(acknowledged);
                if (manifest.sizeBytes() != plan.length() || input.read() != -1) {
                    throw new IOException("OSS multipart draft differs from its exact publication plan");
                }
                var parts = manifest.parts().stream().map(part -> Part.newBuilder()
                        .partNumber((long) part.partNumber()).eTag(part.etag()).build()).toList();
                OssBlobStorage.requireNeverVersionedBucket(client, settings.bucket());
                try {
                    var result = client.completeMultipartUpload(CompleteMultipartUploadRequest.newBuilder()
                            .bucket(settings.bucket()).key(key).uploadId(id).forbidOverwrite(true)
                            .completeMultipartUpload(CompleteMultipartUpload.newBuilder().parts(parts).build())
                            .build(), ONCE);
                    OssMultipartAcknowledgement.completionEtag(settings.bucket(), key,
                            settings.encryption().algorithm(), result);
                    OssBlobStorage.requireUnversionedObject(result.versionId());
                    upload.completed = true;
                    return false;
                } catch (RuntimeException failure) {
                    if (OssBlobStorage.existingObjectConflict(failure)) return true;
                    throw failure;
                }
            }
        }
    }

    private final class Upload implements AutoCloseable {
        private final String key;
        private final String id;
        private boolean completed;

        private Upload(String key, String id) {
            this.key = key;
            this.id = id;
        }

        @Override
        public void close() {
            if (!completed) OssMultipartAbort.requireAbsent(client, settings.bucket(), key, id);
        }
    }
}
