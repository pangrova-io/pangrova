package org.pangrova.filesystem.oss.http;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicInteger;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real pinned OSS SDK and original version receipts over isolated verified TLS. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OssExactReclaimOwnerHttpTest {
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
    void checkedLifecyclePreservesReplacementAndReturnsActualAbsence() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            byte[] data = new byte[]{1, 2, 3};
            var original = write(accessor, location, data, "original");
            var replacement = write(accessor, location, new byte[]{4, 5}, "replacement");
            var checks = new AtomicInteger();
            var first = accessor.reclaimRevisionWithEvidence(location, original, Sha256Digests.sha256Hex(data),
                    checks::incrementAndGet);
            assertThat(first.revision()).isEqualTo(original);
            assertThat(first.observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            assertThat(checks.get()).isGreaterThan(4);
            var retry = accessor.reclaimRevisionWithEvidence(location, original, Sha256Digests.sha256Hex(data),
                    checks::incrementAndGet);
            assertThat(retry.observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
            assertThat(http.deletes).hasValue(1);
            assertThat(accessor.statRevision(location, replacement).size()).isEqualTo(2);
        }
    }

    @Test
    void largeOriginalVersionReclaimsOnlyAfterAllJoinedRangesAndPreservesLaterVersion() throws Exception {
        var location = location();
        int window = ExactObjectRangeTransfer.MAX_RANGE_BYTES;
        byte[] data = new byte[2 * window + 137];
        for (int index = 0; index < data.length; index++) data[index] = (byte) (index % 251);
        String checksum = Sha256Digests.sha256Hex(data);
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            var original = write(accessor, location, data, "large-original");
            byte[] next = {9, 8, 7};
            http.putVersion = "later-version";
            var published = accessor.put(location, "part", new ByteArrayInputStream(next), next.length, null);
            var replacement = location.exactRevision("part", published.immutableVersionId(), published.size());

            var first = accessor.reclaimRevisionWithEvidence(location, original, checksum);
            assertThat(first.revision()).isEqualTo(original);
            assertThat(first.observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            var expectedRanges = List.of("bytes=0-" + (window - 1),
                    "bytes=" + window + "-" + (2 * window - 1),
                    "bytes=" + (2 * window) + "-" + (data.length - 1));
            assertThat(http.exactGets).containsExactly(
                    new OssHttpFixture.ExactGet(original.versionId(), expectedRanges.get(0)),
                    new OssHttpFixture.ExactGet(original.versionId(), expectedRanges.get(1)),
                    new OssHttpFixture.ExactGet(original.versionId(), expectedRanges.get(2)),
                    new OssHttpFixture.ExactGet(original.versionId(), null));
            assertThat(http.deletes).hasValue(1);

            var observed = accessor.reclaimRevisionWithEvidence(location, original, checksum);
            assertThat(observed.observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
            assertThat(http.exactGets).hasSize(5);
            assertThat(http.exactGets).last().isEqualTo(
                    new OssHttpFixture.ExactGet(original.versionId(), expectedRanges.get(0)));
            assertThat(http.deletes).hasValue(1);
            try (var input = accessor.openRevisionRange(location, replacement, 0, next.length)) {
                assertThat(input.readNBytes(next.length)).containsExactly(next);
            }
        }
    }

    @Test
    void identicalContentVersionsRetainIndependentAuthoredIdentities() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            byte[] bytes = {1, 2, 3};
            var first = write(accessor, location, bytes, "version-one");
            assertThat(accessor.statReservedRevision(location, first).immutableVersionId())
                    .isEqualTo(first.versionId());
            // A separate ordinary versioned write, not a second submission of the reserved operation.
            http.putVersion = "version-two";
            var current = accessor.put(location, "part", new ByteArrayInputStream(bytes), bytes.length, null);
            var second = location.exactRevision("part", current.immutableVersionId(), current.size());
            assertThat(first.versionId()).isEqualTo("version-one");
            assertThat(second.versionId()).isEqualTo("version-two");
            assertThat(http.lastPut.authorization()).startsWith("OSS4-HMAC-SHA256 Credential=test-id/");
            try (var input = accessor.openRevisionRange(location, first, 0, -1)) {
                assertThat(input.readAllBytes()).containsExactly(bytes);
            }
            String checksum = Sha256Digests.sha256Hex(bytes);
            assertThat(accessor.reclaimRevisionWithEvidence(location, first, checksum).observation())
                    .isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            assertThat(accessor.reclaimRevisionWithEvidence(location, first, checksum).observation())
                    .isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
            assertThat(http.deletes).hasValue(1);
            assertThat(http.immutableVersions).hasSize(1);
            try (var input = accessor.openRevisionRange(location, second, 0, -1)) {
                assertThat(input.readAllBytes()).containsExactly(bytes);
            }
        }
    }

    @Test
    void invalidReceiptOrUnverifiedStoredContentNeverReclaims() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            byte[] bytes = {1, 2, 3};
            var original = write(accessor, location, bytes, "verified-version");
            assertThatThrownBy(() -> location.exactRevision("part", "null", bytes.length))
                    .isInstanceOf(IllegalArgumentException.class);
            String checksum = Sha256Digests.sha256Hex(bytes);
            var another = new ObjectLocation(location.profile(), "files/another");
            assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(another, original, checksum))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("different storage authority");
            assertThat(http.exactGetRequests).hasValue(0);
            assertThat(http.deletes).hasValue(0);

            // Normal corruption of the fixture's stored bytes with the same admitted size/metadata.
            String key = "/test-bucket/files/part#verified-version";
            var previous = http.immutableVersions.get(key);
            http.immutableVersions.put(key, new OssHttpFixture.Stored(new byte[]{4, 5, 6}, previous.length(),
                    previous.metadata(), previous.encryption(), previous.kmsKey(), previous.version()));
            assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(location, original, checksum))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("digest differs");
            assertThat(http.exactGetRequests).hasValue(1);
            assertThat(http.deletes).hasValue(0);
        }
    }

    @Test
    void cancelledOwnerDoesNotStartAnotherProviderRequest() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            byte[] data = new byte[]{1, 2, 3};
            var original = write(accessor, location, data, "original");
            int gets = http.gets.get();
            var cancellation = new CancellationException("owner retired");
            assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(location, original,
                    Sha256Digests.sha256Hex(data), () -> {
                        throw cancellation;
                    })).isSameAs(cancellation);
            assertThat(http.gets).hasValue(gets);
            assertThat(http.deletes).hasValue(0);
        }
    }

    @Test
    void cancellationDuringBoundedReadStopsTheAuthorizedLifecycleAndKeepsTheObject() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            byte[] data = new byte[200_000];
            var original = write(accessor, location, data, "original");
            int gets = http.gets.get();
            var readChecks = new AtomicInteger();
            var cancellation = new CancellationException("read cancelled");
            assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(location, original,
                    Sha256Digests.sha256Hex(data), () -> {
                        if (http.gets.get() > gets && readChecks.incrementAndGet() >= 2) throw cancellation;
                    })).isSameAs(cancellation);
            assertThat(readChecks.get()).isEqualTo(2);
            assertThat(http.deletes).hasValue(0);
            assertThat(accessor.statRevision(location, original).size()).isEqualTo(data.length);
            try (var read = accessor.openRevisionRange(location, original, 0, 5)) {
                assertThat(read.readAllBytes()).containsExactly(0, 0, 0, 0, 0);
            }
        }
    }

    @Test
    void cancellationAfterAnAcknowledgedRequestReconcilesOnlyUnderTheNextLiveOwner() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            byte[] data = new byte[]{1, 2, 3};
            var original = write(accessor, location, data, "original");
            var cancellation = new CancellationException("owner retired");
            assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(location, original,
                    Sha256Digests.sha256Hex(data), () -> {
                        if (http.deletes.get() != 0) throw cancellation;
                    })).isSameAs(cancellation);
            assertThat(http.deletes).hasValue(1);
            var next = accessor.reclaimRevisionWithEvidence(location, original, Sha256Digests.sha256Hex(data),
                    () -> {});
            assertThat(next.observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
            assertThat(http.deletes).hasValue(1);
        }
    }

    @Test
    void ordinaryServiceFailureCanSettleOnlyThroughIndependentHistoricalAbsence() throws Exception {
        assertAmbiguousDeleteConverges(false);
    }

    @Test
    void ordinaryTransportResponseLossCanSettleWithoutRepeatingDelete() throws Exception {
        assertAmbiguousDeleteConverges(true);
    }

    private void assertAmbiguousDeleteConverges(boolean loseResponse) throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            byte[] data = new byte[]{1, 2, 3};
            var original = write(accessor, location, data, "original");
            var replacement = write(accessor, location, new byte[]{4, 5}, "replacement");
            http.loseExactDeleteResponse = loseResponse;
            if (!loseResponse) {
                http.exactDeleteStatus = 500;
                http.exactDeleteCode = "InternalError";
            }
            var evidence = accessor.reclaimRevisionWithEvidence(location, original, Sha256Digests.sha256Hex(data));
            assertThat(evidence.revision()).isEqualTo(original);
            assertThat(evidence.observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            assertThat(evidence.absenceReason()).isEqualTo(ExactObjectAbsenceReason.NO_SUCH_VERSION);
            assertThat(http.deletes).hasValue(1);
            assertThat(http.exactGetRequests).hasValue(2);
            assertThat(http.lastExactGetVersion).isEqualTo(original.versionId());
            assertThat(accessor.statRevision(location, replacement).size()).isEqualTo(2);
        }
    }

    @Test
    void ambiguousDeletionWithStillPresentOriginalOrGenericAbsenceDoesNotSettle() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            byte[] data = new byte[]{1, 2, 3};
            var original = write(accessor, location, data, "original");
            http.exactDeleteStatus = 500;
            http.exactDeleteCode = "InternalError";
            http.ignoreExactDelete = true;
            assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(location, original,
                    Sha256Digests.sha256Hex(data))).isInstanceOf(PangrovaException.class)
                    .hasMessageContaining("exact delete unacknowledged")
                    .satisfies(failure -> assertThat(failure.getSuppressed()).singleElement()
                            .satisfies(observation -> assertThat(observation.getMessage()).contains("still present")));
            assertThat(http.deletes).hasValue(1);
            assertThat(http.exactGetRequests).hasValue(2);
            assertThat(accessor.statRevision(location, original).size()).isEqualTo(3);

            // A separate originally authored version whose exact presence is unknown after the request.
            var another = write(accessor, location, data, "another");
            http.ignoreExactDelete = false;
            http.missingVersionCode = "NoSuchBucket";
            assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(location, another,
                    Sha256Digests.sha256Hex(data))).isInstanceOf(PangrovaException.class)
                    .hasMessageContaining("exact delete unacknowledged")
                    .satisfies(failure -> assertThat(failure.getSuppressed()).hasSize(1));
            assertThat(http.deletes).hasValue(2);
            assertThat(http.exactGetRequests).hasValue(4);
        }
    }

    @Test
    void definitiveDeleteDenialDoesNotIssueAbsenceObservation() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            for (String code : new String[]{"AccessDenied", "NoSuchBucket"}) {
                byte[] data = new byte[]{1, 2, 3};
                var original = write(accessor, location, data, code);
                int reads = http.exactGetRequests.get();
                int deletes = http.deletes.get();
                http.exactDeleteStatus = "AccessDenied".equals(code) ? 403 : 404;
                http.exactDeleteCode = code;
                assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(location, original,
                        Sha256Digests.sha256Hex(data))).isInstanceOf(PangrovaException.class);
                assertThat(http.exactGetRequests).hasValue(reads + 1);
                assertThat(http.deletes).hasValue(deletes + 1);
                assertThat(accessor.statRevision(location, original).size()).isEqualTo(3);
            }
        }
    }

    @Test
    void mismatchedDeleteAcknowledgementDoesNotAuthorizeInferenceFromObservation() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            byte[] data = new byte[]{1, 2, 3};
            var original = write(accessor, location, data, "original");
            http.ignoreExactDelete = true;
            http.deleteVersion = "other-version";
            assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(location, original,
                    Sha256Digests.sha256Hex(data))).isInstanceOf(PangrovaException.class)
                    .hasMessageContaining("did not acknowledge the data version");
            assertThat(http.deletes).hasValue(1);
            assertThat(http.exactGetRequests).hasValue(1);
            assertThat(accessor.statRevision(location, original).size()).isEqualTo(3);
        }
    }

    @Test
    void mismatchedDeleteAcknowledgementConvergesOnlyThroughNextLiveExactReadWithoutAnotherMutation()
            throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            byte[] bytes = {1, 2, 3};
            var original = write(accessor, location, bytes, "committed-version");
            String checksum = Sha256Digests.sha256Hex(bytes);
            http.deleteVersion = "other-version";
            assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(location, original, checksum))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("did not acknowledge");
            assertThat(http.deletes).hasValue(1);
            assertThat(http.exactGetRequests).hasValue(1);
            var observed = accessor.reclaimRevisionWithEvidence(location, original, checksum);
            assertThat(observed.observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
            assertThat(observed.absenceReason()).isEqualTo(ExactObjectAbsenceReason.NO_SUCH_VERSION);
            assertThat(http.deletes).hasValue(1);
            assertThat(http.exactGetRequests).hasValue(2);
        }
    }

    @Test
    void ownerRetirementDuringIndependentPositiveObservationCannotReturnTheReceipt() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            byte[] data = new byte[]{1, 2, 3};
            var original = write(accessor, location, data, "original");
            http.exactDeleteStatus = 500;
            http.exactDeleteCode = "InternalError";
            var retired = new CancellationException("owner retired during observation");
            assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(location, original,
                    Sha256Digests.sha256Hex(data), () -> {
                        if (http.deletes.get() > 0 && http.exactGetRequests.get() == 2) throw retired;
                    })).isSameAs(retired);
            assertThat(retired.getSuppressed()).hasSize(1);
            assertThat(http.deletes).hasValue(1);
            assertThat(http.exactGetRequests).hasValue(2);
        }
    }

    @Test
    void ownerRetirementAfterUncertainRequestPreventsConfirmationUntilASeparateLiveOwner() throws Exception {
        var location = location();
        try (var provider = provider()) {
            var accessor = provider.accessor(location.profile());
            byte[] data = new byte[]{1, 2, 3};
            var original = write(accessor, location, data, "original");
            http.exactDeleteStatus = 500;
            http.exactDeleteCode = "InternalError";
            var retired = new CancellationException("owner retired after request");
            assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(location, original,
                    Sha256Digests.sha256Hex(data), () -> {
                        if (http.deletes.get() > 0) throw retired;
                    })).isSameAs(retired);
            assertThat(retired.getSuppressed()).hasSize(1);
            assertThat(http.deletes).hasValue(1);
            assertThat(http.exactGetRequests).hasValue(1);
            var evidence = accessor.reclaimRevisionWithEvidence(location, original, Sha256Digests.sha256Hex(data));
            assertThat(evidence.observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
            assertThat(http.deletes).hasValue(1);
            assertThat(http.exactGetRequests).hasValue(2);
        }
    }

    private ExactObjectRevision write(ObjectStoreAccessor accessor, ObjectLocation location, byte[] data, String version)
            throws Exception {
        http.putVersion = version;
        return accessor.putReservedRevision(location, "part", new ByteArrayInputStream(data), data.length, null);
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
