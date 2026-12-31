package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Real versioned OSS provider deletion for one original typed Training Dataset export. The
 * Meta Dataset lifecycle owns source holds, manifest publication and exact reclaim receipts.
 */
class MetaDatasetOssReclaimTest extends MetaDatasetExportFixture {

    @Test
    void publishedOssOriginalVersionIsReclaimedThroughExactProviderDeletion(@org.junit.jupiter.api.io.TempDir Path crypto)
            throws Exception {
        try (var ca = new TestTlsAuthority(crypto);
             var wire = OssVersionedObjectFixture.exactRetirement(
                     TestHttpsEndpoint.serverContext(ca.root(), ca.issue("dataset-reclaim", "localhost", false)),
                     MetaDatasetOssReclaimTest::ossCrc64);
             var provider = new org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider(
                     new StaticCredentialsProvider("fixture", "fixture"),
                     TestHttpsEndpoint.trustContext(ca.root()))) {
            var retention = now.plusSeconds(180);
            var selected = declare("oss_reclaim", TrainingDatasetReadStrategy.MATERIALIZED, retention);
            var key = selected.key();
            var id = key.id();
            String staging = "oss://warehouse/oss-reclaim/training-generation";
            var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                    org.pangrova.protocol.storage.ArtifactStorageAuthorityContract.REVISION_PROFILE,
                    StorageType.OSS, staging, wire.endpoint(), "cn-hangzhou", Map.of(),
                    Map.of("path-style-access", "true"));
            var job = job(id, now, 1, selected.logical().sourceSnapshots(), staging,
                    "oss-reclaim-job", "oss-reclaim-generation");
            var frozen = binding(job, true).toBuilder();
            frozen.getStorageAuthorityBuilder().setRequireS3Version(false)
                    .setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS)
                    .setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(
                            java.util.HexFormat.of().parseHex(location.revisionScopeSha256())));
            bind(selected, job, frozen.build(), 4096);
            var jobs = new MetaGenerationJobs(meta::runtime);
            var execution = new GenerationJobKey(id.tenantId(), job.jobId()).executionId();
            var anchors = meta.anchors();
            var anchor = anchors.tryAcquire(execution, MetaFileFixture.OWNER, MetaFileFixture.INCARNATION,
                    Duration.ofSeconds(60)).orElseThrow();
            ExactObjectRevision original;
            String replacementVersion;
            var accessor = provider.accessor(location.profile());
            GenerationManifest manifest;
            try {
                var lease = jobs.claimNextPage(id.tenantId(), job.jobId(), anchor, meta.epoch(),
                        Duration.ofSeconds(30), Instant.now()).orElseThrow();
                byte[] originalBytes = new byte[200_000];
                Arrays.fill(originalBytes, (byte) 7);
                var stat = accessor.put(location, "part.arrow", new ByteArrayInputStream(originalBytes),
                        originalBytes.length, null);
                original = location.exactRevision("part.arrow", stat.immutableVersionId(), stat.size());
                // The replacement becomes current; only the original immutable version may be reclaimed.
                var replacement = accessor.put(location, "part.arrow", new ByteArrayInputStream(new byte[] {9}),
                        1, null);
                replacementVersion = replacement.immutableVersionId();
                var output = new GenerationOutput("original-object", staging + "/part.arrow", "TABULAR_DATA",
                        lease.pageId(), 0, GenerationOutputScope.WORK_UNIT, stat.size(), 3,
                        org.pangrova.common.crypto.Sha256Digests.sha256Hex(originalBytes), "", "",
                        Optional.of(original));
                byte[] report = report(job, lease, GenerationExecutionOwner.from(anchor), java.util.List.of(output));
                jobs.recordDispatch(lease, WORKER, WORKER + ".worker.example", 8090,
                        TaskReport.parseFrom(report).getAttempt().toByteArray());
                assertThat(jobs.completePage(completion(lease, report, java.util.List.of(output)))).isTrue();
                var published = jobs.published(id.tenantId(), job.jobId()).orElseThrow();
                manifest = published.manifest();
                store().markPublished(key, manifest, selected.intent(),
                        value -> assertThat(published.outputs()).containsExactly(value), now);
            } finally {
                assertThat(anchors.release(anchor)).isTrue();
            }
            var lifecycle = store();
            var expired = retention.plusSeconds(1);
            lifecycle.retire(key, now);
            var releases = lifecycle.claimSourceReleases(key, expired);
            assertThat(releases).hasSize(1);
            lifecycle.acknowledgeSourceRelease(releases.get(0), expired);
            var receipts = lifecycle.artifactReclaimCandidates(key, 1, expired, Optional.of(manifest));
            assertThat(receipts).hasSize(1);
            var receipt = receipts.get(0);
            assertThat(receipt.exactRevision()).contains(original);
            assertThat(receipt.s3VersionId()).isEmpty();
            assertThat(lifecycle.artifactReclaimCurrent(key, receipt, expired)).isTrue();
            assertThat(lifecycle.reserveArtifactReclaim(key, receipt, original, expired)).isTrue();
            var completion = org.pangrova.coordinator.feature.DatasetArtifactReclaimTestSupport.reclaim(
                    frozen.build().getStorageAuthority(), job.jobId(), location, receipt, accessor,
                    () -> assertThat(lifecycle.artifactReclaimCurrent(key, receipt, expired)).isTrue(),
                    selected.definition().retentionUntil(),
                    Clock.fixed(expired, ZoneOffset.UTC),
                    ack -> assertThat(lifecycle.recordArtifactReclaimed(key, ack, expired)).isTrue());
            assertThat(completion.evidence().observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            assertThat(lifecycle.recordArtifactReclaimed(key, completion, expired)).isTrue();
            assertThat(lifecycle.recordArtifactReclaimed(key, DatasetRetentionPollOracle.observed(receipt), expired))
                    .isFalse();
            assertThat(lifecycle.finishRetirement(key, expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
            assertThat(wire.historicalObject("/warehouse/oss-reclaim/training-generation/part.arrow",
                    original.versionId())).isEmpty();
            assertThat(wire.historicalObject("/warehouse/oss-reclaim/training-generation/part.arrow",
                    replacementVersion)).isPresent();
        }
    }

    private static long ossCrc64(byte[] bytes) {
        var crc = new com.aliyun.sdk.service.oss2.hash.CRC64();
        crc.update(bytes, 0, bytes.length);
        return crc.getValue();
    }
}
