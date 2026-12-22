package org.pangrova.testing.integration.control.file;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;
import org.pangrova.metadata.file.StageExactOssFixture;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.RetainedStageFileWindow;
import org.pangrova.protocol.stage.RetainedStageFileAdmission;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.worker.copy.WorkerRetainedStageFileReader;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerRetainedStageFileReaderFixtureTest {
    @Test
    void historicalWindowReturnsOnlyAfterOriginalProviderAndClaimJoin(@TempDir Path root) throws Exception {
        var coordinator = Clock.fixed(Instant.ofEpochMilli(100), ZoneOffset.UTC);
        UUID generation = UUID.randomUUID();
        var worker = worker();
        var originalBytes = new byte[] {1, 2, 3, 4};
        try (var storage = new StageExactOssFixture(root);
                var writer = storage.provider();
                var keys = ManagedFileCapabilityKeyring.resolve(generation, Map.of(generation, "fixture"),
                        key -> Base64.getEncoder().encodeToString(new byte[32]))) {
            var location = storage.location("managed");
            var accessor = writer.accessor(location.profile());
            var immutable = accessor.putReservedRevision(location, "file.bin", new ByteArrayInputStream(originalBytes),
                    originalBytes.length, "application/octet-stream");
            accessor.putReservedRevision(location, "file.bin", new ByteArrayInputStream(new byte[4]), 4,
                    "application/octet-stream");
            var contents = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), Sha256Digests.sha256Hex(originalBytes),
                    originalBytes.length);
            var revision = new ManagedFileRevision(UUID.randomUUID(), contents, "application/octet-stream", immutable);
            var reference = keys.exactReference(revision);
            var admitted = admission(worker, reference, revision);
            var original = admitted.window(UUID.randomUUID());
            var expected = new WorkerRetainedStageFileReader.Grant(original, admitted, reference, revision);
            var peer = certificate(storage);
            var joined = new AtomicBoolean();
            var receipt = new AtomicBoolean();
            try (var provider = storage.provider()) {
                var reader = new WorkerRetainedStageFileReader(worker, location, keys, () -> provider,
                        (caller, request) -> {
                            assertThat(caller).isSameAs(peer);
                            assertThat(request).isEqualTo(original);
                            return claim(expected, joined, false);
                        }, selected -> {
                            assertThat(selected).isSameAs(admitted);
                            return local(joined, receipt, new AtomicBoolean());
                        }, coordinator);
                var observed = reader.read(peer, original);
                observed.require(original);
                assertThat(joined).isTrue();
                assertThat(receipt).isTrue();
                assertThat(observed.content()).containsExactly(2, 3);
                observed.content()[0] = 0;
                assertThat(observed.content()).containsExactly(2, 3);
            }
            var failedClosed = new AtomicBoolean();
            var failedDrain = new AtomicBoolean();
            var cancelled = new IllegalStateException("Original fixture task stopped before storage");
            var cancelledReader = new WorkerRetainedStageFileReader(worker, location, keys,
                    () -> { throw new AssertionError("Stopped task must not open storage"); },
                    (caller, request) -> claim(expected, failedClosed, false),
                    selected -> new WorkerRetainedStageFileReader.LocalTask() {
                        @Override public void requireCurrent() { throw cancelled; }
                        @Override public void joined() { throw new AssertionError("Failed read is not success"); }
                        @Override public void failedAndJoined() {
                            assertThat(failedClosed).isTrue();
                            assertThat(failedDrain.compareAndSet(false, true)).isTrue();
                        }
                    }, coordinator);
            assertThatThrownBy(() -> cancelledReader.read(peer, original)).isSameAs(cancelled);
            assertThat(failedDrain).isTrue();

            var other = admission(worker(), reference, revision);
            var foreignWindow = other.window(original.issuance());
            var wrongWorker = new WorkerRetainedStageFileReader.Grant(foreignWindow, other, reference, revision);
            var refused = new WorkerRetainedStageFileReader(worker, location, keys,
                    () -> { throw new AssertionError("Unassigned Worker must not open storage"); },
                    (caller, request) -> claim(wrongWorker, new AtomicBoolean(), false),
                    selected -> { throw new AssertionError("Unassigned Worker must not register a task"); }, coordinator);
            assertThatThrownBy(() -> refused.read(peer, foreignWindow)).isInstanceOf(IllegalStateException.class);
            try (var provider = storage.provider()) {
                var notJoined = new AtomicBoolean();
                var notReported = new AtomicBoolean();
                var notDrained = new AtomicBoolean();
                var uncertain = new WorkerRetainedStageFileReader(worker, location, keys, () -> provider,
                        (caller, request) -> claim(expected, notJoined, true),
                        selected -> local(notJoined, notReported, notDrained), coordinator);
                assertThatThrownBy(() -> uncertain.read(peer, original))
                        .isInstanceOf(IOException.class).hasMessage("Claim did not join");
                assertThat(notReported).isFalse();
                assertThat(notDrained).isFalse();
            }
            try (var provider = storage.provider()) {
                var claimClosed = new AtomicBoolean();
                var notReported = new AtomicBoolean();
                var notDrained = new AtomicBoolean();
                var closeFailure = new IllegalStateException("Fixture provider close unconfirmed");
                var uncertain = new WorkerRetainedStageFileReader(worker, location, keys,
                        () -> unconfirmedClose(provider, closeFailure),
                        (caller, request) -> claim(expected, claimClosed, false),
                        selected -> local(claimClosed, notReported, notDrained), coordinator);
                assertThatThrownBy(() -> uncertain.read(peer, original)).isSameAs(closeFailure);
                assertThat(claimClosed).isTrue();
                assertThat(notReported).isFalse();
                assertThat(notDrained).isFalse();
            }
        }
    }

    @Test
    void boundedWireRoundTripsTheOriginalWindow() throws Exception {
        var window = new RetainedStageFileWindow(UUID.randomUUID(), "a".repeat(64), 11,
                RetainedStageFileWindow.MAX_BYTES);
        var request = CompactionStageFrames.write(window, RetainedStageFileWindow.MAX_REQUEST_BYTES);
        assertThat(RetainedStageFileWindow.decode(new ByteArrayInputStream(request))).isEqualTo(window);
        var reply = CompactionStageFrames.encode(new RetainedStageFileWindow.Joined(window, new byte[window.bytes()]),
                RetainedStageFileWindow.MAX_REPLY_BYTES).read(RetainedStageFileWindow.Joined.class);
        reply.require(window);
        assertThat(reply.content()).hasSize(window.bytes());
        assertThatThrownBy(() -> reply.require(new RetainedStageFileWindow(window.issuance(),
                window.admissionSha256(), 12, window.bytes()))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> RetainedStageFileWindow.decode(new ByteArrayInputStream(
                new byte[RetainedStageFileWindow.MAX_REQUEST_BYTES + 1]))).isInstanceOf(IOException.class);
    }

    private static RetainedStageFileAdmission admission(WorkerExecutionIdentity worker,
            ExactManagedFileReference reference, ManagedFileRevision revision) {
        var identity = new RetainedStageFileAdmission.Identity(new SourceCatalogDeployment("catalog", "inc", 1),
                new SourceTableKey("tenant", new SchemaTableName("db", "table")),
                new SourceRetentionIdentity(4, "a".repeat(64), "b".repeat(64), "c".repeat(64)), "media",
                reference.publicationId(), Sha256Digests.sha256Hex(reference.uri()), reference.object().checksum(),
                revision.revision(), 1, 2);
        var task = TaskAttemptId.newBuilder().setTaskId("retained-file-task").setQueryOrJobId("query")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(1).setWorkerExecutionIdentity(worker.toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                        .setOwnerIncarnation("process").setFencingToken(7));
        var draft = TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(task).setDeadlineEpochMs(101).build();
        return new RetainedStageFileAdmission(draft.toBuilder()
                .setCanonicalRequestChecksum(RetainedStageFileAdmission.checksum(draft, identity)).build(), identity);
    }

    private static WorkerRetainedStageFileReader.LocalTask local(AtomicBoolean joined, AtomicBoolean receipt,
            AtomicBoolean failedDrain) {
        return new WorkerRetainedStageFileReader.LocalTask() {
            @Override public void requireCurrent() { assertThat(receipt).isFalse(); }

            @Override public void joined() {
                assertThat(joined).isTrue();
                receipt.set(true);
            }

            @Override public void failedAndJoined() {
                failedDrain.set(true);
            }
        };
    }

    private static org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider unconfirmedClose(
            org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider provider, RuntimeException failure) {
        return new org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider() {
            @Override public org.pangrova.common.enums.StorageType storageType() { return provider.storageType(); }
            @Override public org.pangrova.filesystem.api.object.ObjectStoreAccessor accessor(
                    org.pangrova.filesystem.api.profile.StorageProfile profile) {
                return provider.accessor(profile);
            }
            @Override public void close() {
                provider.close();
                throw failure;
            }
        };
    }

    private static WorkerRetainedStageFileReader.Claim claim(WorkerRetainedStageFileReader.Grant grant,
            AtomicBoolean joined, boolean uncertain) {
        return new WorkerRetainedStageFileReader.Claim() {
            @Override public WorkerRetainedStageFileReader.Grant current() { return grant; }

            @Override public void close() throws IOException {
                if (uncertain) throw new IOException("Claim did not join");
                joined.set(true);
            }
        };
    }

    private static X509Certificate certificate(StageExactOssFixture storage) throws Exception {
        try (var input = Files.newInputStream(storage.trustRoot())) {
            return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
        }
    }

    private static WorkerExecutionIdentity worker() {
        return new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
    }
}
