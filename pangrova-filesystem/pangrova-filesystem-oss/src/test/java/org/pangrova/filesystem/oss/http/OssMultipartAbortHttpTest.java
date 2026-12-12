package org.pangrova.filesystem.oss.http;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual OSS SDK/provider over verified loopback TLS; only temporary upload parts are involved. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OssMultipartAbortHttpTest {
    @TempDir static Path directory;
    private OssHttpFixture http;

    @BeforeAll void start() throws Exception { http = new OssHttpFixture(directory); }
    @AfterAll void stop() throws Exception { if (http != null) http.close(); }

    @BeforeEach void reset() {
        http.reset();
        http.versionedMode = true;
        http.filePlaneMode = true;
        http.versioning = "Enabled";
    }

    @Test
    void exactAbortAndAlreadyAbsentRetryDoNotRemoveACommittedObject() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            var initial = accessor.beginMultipart(location, "part", null);
            var part = accessor.uploadPart(initial, 1, new ByteArrayInputStream(new byte[]{1, 2, 3}), 3);
            http.putVersion = "committed";
            accessor.completeMultipart(initial, List.of(part));
            var upload = accessor.beginMultipart(location, "part", null);
            accessor.uploadPart(upload, 1, new ByteArrayInputStream(new byte[]{8, 9}), 2);
            accessor.abortMultipart(upload);
            accessor.abortMultipart(upload);
            assertExactProbe(upload, 2);
            assertThat(http.multipart).doesNotContainKey(upload.uploadId());
            assertThat(http.abortedUploads).hasValue(1);
            assertThat(http.deletes).hasValue(0);
            assertThat(accessor.head(location, "part").immutableVersionId()).isEqualTo("committed");
        }
    }

    @Test
    void serviceFailureSettlesOnlyAfterIndependentExactAbsence() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            var upload = accessor.beginMultipart(location, "part", null);
            http.multipartAbortStatus = 500;
            http.multipartAbortCode = "InternalError";
            accessor.abortMultipart(upload);
            assertExactProbe(upload, 1);
            assertThat(http.multipart).doesNotContainKey(upload.uploadId());
        }
    }

    @Test
    void transportResponseLossCanConvergeWithoutRepeatingTheAbort() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            var upload = accessor.beginMultipart(location, "part", null);
            http.loseAbortResponse = true;
            accessor.abortMultipart(upload);
            assertExactProbe(upload, 1);
            assertThat(http.abortedUploads).hasValue(1);
        }
    }

    @Test
    void acknowledgedAbortWithStillOpenUploadDoesNotReleaseIt() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            var upload = accessor.beginMultipart(location, "part", null);
            http.retainMultipart = true;
            assertThatThrownBy(() -> accessor.abortMultipart(upload)).isInstanceOf(PangrovaException.class)
                    .hasMessageContaining("remains present");
            assertExactProbe(upload, 1);
            assertThat(http.multipart).containsKey(upload.uploadId());
        }
    }

    @Test
    void uncertainAbsentUploadDoesNotSettleOnGenericNotFoundOrDeniedProbe() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            var upload = accessor.beginMultipart(location, "part", null);
            http.multipartAbortStatus = 500;
            http.multipartAbortCode = "InternalError";
            http.multipartProbeStatus = 404;
            http.multipartProbeCode = "NoSuchKey";
            assertThatThrownBy(() -> accessor.abortMultipart(upload)).isInstanceOf(PangrovaException.class);
            assertExactProbe(upload, 1);
            http.multipartProbeStatus = 403;
            http.multipartProbeCode = "AccessDenied";
            assertThatThrownBy(() -> accessor.abortMultipart(upload)).isInstanceOf(PangrovaException.class);
            assertExactProbe(upload, 2);
            http.multipartProbeStatus = 0;
            accessor.abortMultipart(upload);
            assertExactProbe(upload, 3);
        }
    }

    @Test
    void definitiveAbortFailuresDoNotIssueAnExtraProviderRequest() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            var upload = accessor.beginMultipart(location, "part", null);
            http.multipartAbortStatus = 403;
            http.multipartAbortCode = "AccessDenied";
            assertThatThrownBy(() -> accessor.abortMultipart(upload)).isInstanceOf(PangrovaException.class);
            http.multipartAbortStatus = 404;
            http.multipartAbortCode = "NoSuchKey";
            assertThatThrownBy(() -> accessor.abortMultipart(upload)).isInstanceOf(PangrovaException.class);
            assertThat(http.abortRequests).hasValue(2);
            assertThat(http.multipartProbes).hasValue(0);
            assertThat(http.multipart).containsKey(upload.uploadId());
        }
    }

    @Test
    void incompleteUploadIdentityIsRejectedBeforeProviderIo() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            assertThatThrownBy(() -> accessor.abortMultipart(new MultipartUpload(" ", location, "part")))
                    .isInstanceOfSatisfying(PangrovaException.class, failure -> assertThat(failure.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.FILE_UPLOAD_STATE_INVALID));
            assertThat(http.abortRequests).hasValue(0);
            assertThat(http.multipartProbes).hasValue(0);
        }
    }

    private void assertExactProbe(MultipartUpload upload, int requests) {
        assertThat(http.abortRequests).hasValue(requests);
        assertThat(http.multipartProbes).hasValue(requests);
        assertThat(http.lastAbort.key()).isEqualTo("/test-bucket/files/part");
        assertThat(http.lastProbe.key()).isEqualTo(http.lastAbort.key());
        assertThat(http.lastAbort.uploadId()).isEqualTo(upload.uploadId());
        assertThat(http.lastProbe.uploadId()).isEqualTo(upload.uploadId());
        assertThat(http.lastProbe.maxParts()).isEqualTo("1");
        assertThat(http.lastProbe.authorization()).startsWith("OSS4-HMAC-SHA256");
    }

    private ObjectLocation location() {
        var profile = new StorageProfile("files", StorageType.OSS, "test-bucket", "files", http.endpoint.toString(),
                "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
        return new ObjectLocation(profile, "files");
    }

    private OssObjectStoreAccessorProvider provider() throws Exception {
        return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("test-id", "test-secret"),
                http.trustContext());
    }
}
