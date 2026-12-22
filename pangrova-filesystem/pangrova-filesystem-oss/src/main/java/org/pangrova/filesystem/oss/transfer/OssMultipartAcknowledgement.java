package org.pangrova.filesystem.oss.transfer;

import com.aliyun.sdk.service.oss2.models.CompleteMultipartUploadResult;
import com.aliyun.sdk.service.oss2.models.InitiateMultipartUploadResult;
import com.aliyun.sdk.service.oss2.models.UploadPartResult;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;

/** Original provider receipts shared by all OSS multipart publication owners. */
public final class OssMultipartAcknowledgement {
    private static final int SUCCESS = 200;

    private OssMultipartAcknowledgement() { }

    /** Returns the provider-issued upload ID only after checking the original target. */
    public static String uploadId(String bucket, String key, InitiateMultipartUploadResult result) {
        var acknowledged = result.initiateMultipartUpload();
        if (result.statusCode() != SUCCESS || acknowledged == null
                || !bucket.equals(acknowledged.bucket()) || !key.equals(acknowledged.key())
                || acknowledged.uploadId() == null || acknowledged.uploadId().isBlank()) {
            throw unavailable("OSS multipart initiation did not acknowledge its target and upload id");
        }
        return acknowledged.uploadId();
    }

    /** Returns the original acknowledged part ETag for multipart completion. */
    public static String partEtag(UploadPartResult result) {
        if (result.statusCode() != SUCCESS || result.eTag() == null || result.eTag().isBlank()) {
            throw unavailable("OSS multipart part did not acknowledge successful storage and ETag");
        }
        return result.eTag();
    }

    /** Checks the acknowledged target and encryption identity before returning the completion ETag. */
    public static String completionEtag(String bucket, String key, String encryption,
            CompleteMultipartUploadResult result) {
        var completed = result.completeMultipartUpload();
        if (result.statusCode() != SUCCESS || completed == null
                || !bucket.equals(completed.bucket()) || !key.equals(completed.key())
                || completed.eTag() == null || completed.eTag().isBlank()
                || !encryption.equals(result.headers().get("x-oss-server-side-encryption"))) {
            throw unavailable("OSS multipart completion did not acknowledge its exact target");
        }
        return completed.eTag();
    }

    private static PangrovaException unavailable(String message) {
        return new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE, message);
    }
}
