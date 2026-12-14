package org.pangrova.filesystem.oss.http;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestReporter;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real official SDK listing over verified TLS with normal large directory pages. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OssBoundedListingHttpTest {
    private static final int PAGE_ITEMS = 1000;
    private static final int CONTROL_BYTES = 64 * 1024;
    @TempDir static Path directory;
    private OssHttpFixture http;

    @BeforeAll void start() throws Exception { http = new OssHttpFixture(directory); }

    @AfterAll void stop() throws Exception { if (http != null) http.close(); }

    @BeforeEach void reset() {
        http.reset();
        http.filePlaneMode = true;
    }

    @Test
    void largeDirectoryReopensSameOpaqueCursorWithSmallerPagesWithoutMissingObjects(TestReporter metrics)
            throws Exception {
        var location = location();
        var expected = new ArrayList<String>();
        for (int index = 0; index < 1200; index++) {
            String path = "folder/part-" + String.format(java.util.Locale.ROOT, "%04d", index)
                    + "-" + "frames-".repeat(42) + ".parquet";
            expected.add(path);
            http.objects.put("/test-bucket/files/" + path,
                    new OssHttpFixture.Stored(new byte[]{1, 2, 3}, 3, Map.of(), "AES256", null, "original"));
        }

        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            var collected = new ArrayList<FileStat>();
            String cursor = null;
            int pages = 0;
            int consumedRequests = 0;
            do {
                String previousCursor = cursor;
                var listing = accessor.list(location, "folder", cursor, PAGE_ITEMS);
                collected.addAll(listing.files());
                cursor = listing.nextPageToken();
                var attempts = List.copyOf(http.listRequests);
                var requests = attempts.subList(consumedRequests, attempts.size());
                assertThat(requests).isNotEmpty().hasSizeLessThanOrEqualTo(11)
                        .allSatisfy(request -> assertThat(request.token()).isEqualTo(previousCursor));
                for (int index = 1; index < requests.size(); index++) {
                    assertThat(requests.get(index).maxKeys()).isEqualTo(
                            Math.max(1, requests.get(index - 1).maxKeys() / 2));
                    assertThat(requests.get(index - 1).responseBytes()).isGreaterThan(CONTROL_BYTES);
                }
                assertThat(requests.get(requests.size() - 1).responseBytes()).isLessThanOrEqualTo(CONTROL_BYTES);
                assertThat(listing.files()).hasSizeLessThanOrEqualTo(PAGE_ITEMS);
                consumedRequests = attempts.size();
                assertThat(++pages).isLessThanOrEqualTo(20);
                if (cursor != null) assertThat(cursor).startsWith("listing+cursor/").isNotEqualTo(previousCursor);
            } while (cursor != null);
            assertThat(collected).extracting(FileStat::path).containsExactlyElementsOf(expected);
            assertThat(collected).allSatisfy(stat -> {
                assertThat(stat.size()).isEqualTo(3);
                assertThat(stat.immutableVersionId()).isNull();
            });
            assertThat(http.listRequests).anySatisfy(request ->
                    assertThat(request.responseBytes()).isGreaterThan(CONTROL_BYTES));
            metrics.publishEntry(Map.of("objects", Integer.toString(collected.size()), "pages", Integer.toString(pages),
                    "requests", Integer.toString(consumedRequests),
                    "oversizedResponses", Long.toString(http.listRequests.stream()
                            .filter(request -> request.responseBytes() > CONTROL_BYTES).count())));
        }
    }

    @Test
    void malformedPagesNeverAuthorizeACompletedDirectoryScanOrRepeatAnOpaqueCursor() throws Exception {
        var location = location();
        String repeated = "<NextContinuationToken>listing+cursor/1</NextContinuationToken>";
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            for (var fields : List.of("", "<IsTruncated>true</IsTruncated>",
                    "<IsTruncated>false</IsTruncated>" + repeated, "<IsTruncated>true</IsTruncated>" + repeated)) {
                http.listResponse = "<ListBucketResult>" + fields + "</ListBucketResult>";
                assertThatThrownBy(() -> accessor.list(location, "folder", "listing+cursor/1", PAGE_ITEMS))
                        .as("invalid fields: %s", fields).isInstanceOfSatisfying(PangrovaException.class, failure ->
                                assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE));
            }
            assertThat(http.listRequests).hasSize(4);
        }
    }

    @Test
    void ordinaryProviderFailureDoesNotReduceOrReissueThePage() throws Exception {
        var location = location();
        http.listErrorStatus = 503;
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            assertThatThrownBy(() -> accessor.list(location, "folder", null, PAGE_ITEMS))
                    .isInstanceOfSatisfying(PangrovaException.class, failure ->
                            assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE));
            assertThat(http.listRequests).containsExactly(new OssHttpFixture.ListRequest(null, PAGE_ITEMS, 0));
        }
    }

    private ObjectLocation location() {
        var profile = new StorageProfile("files", StorageType.OSS, "test-bucket", "files", http.endpoint.toString(),
                "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
        return new ObjectLocation(profile, "files");
    }

    private OssObjectStoreAccessorProvider provider() throws Exception {
        return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("test-id", "test-key"),
                http.trustContext());
    }
}
