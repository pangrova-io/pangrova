package org.pangrova.testing.integration.catalog;

import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.paimon.PaimonRetainedFileScan;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.OssExecutionSettings;
import org.pangrova.protocol.v2.S3ExecutionSettings;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.catalog.PaimonRetainedWorkerReadFixture;

import java.time.Duration;
import java.util.HashMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercise the private Worker byte ranges with exact SDK members and a live Meta execution lease. */
final class PaimonSdkRetainedWorkerReads {
    private PaimonSdkRetainedWorkerReads() {}

    static void verify(MetaFileFixture authority, PaimonSdkCapture.Image image,
            SourceCatalogDeclaration declaration, PaimonSdkStorageProbe objects, ObjectLocation location)
            throws Exception {
        var publication = image.request().accepted();
        var anchors = authority.anchors();
        var anchor = anchors.tryAcquireLimitedQuery(UUID.randomUUID().toString(), MetaFileFixture.OWNER,
                MetaFileFixture.INCARNATION, Duration.ofSeconds(30), publication.root().tenant(), 8)
                .orElseThrow().anchor();
        Runnable checkpoint = () -> {
            if (!anchors.current(anchor.executionId()).filter(anchor::equals).isPresent()) {
                throw new SecurityException("Original Meta execution retired");
            }
        };
        try (var reader = PaimonRetainedFileScan.open(image.request(), image.members().iterator(), location,
                objects::provider, proof -> {
                    assertThat(proof).isEqualTo(publication);
                    checkpoint.run();
                })) {
            var candidates = reader.splits().stream().map(split -> reader.nativeCandidate(split, declaration)).toList();
            for (int start = 0; start < candidates.size(); start += 2) {
                var batch = new java.util.ArrayList<>(candidates.subList(start, Math.min(start + 2, candidates.size())));
                java.util.Collections.reverse(batch);
                var resolved = batch.stream().map(candidate -> resolve(image, declaration, candidate)).toList();
                assertThat(resolved.stream().map(PaimonRetainedFileRead::candidate)).containsExactlyElementsOf(batch);
                for (var file : resolved) {
                    verifyRange(task(anchor, declaration, file, location), file, checkpoint, objects);
                }
            }
            var split = reader.splits().get(0);
            var candidate = reader.nativeCandidate(split, declaration);
            long other = (candidate.ordinal() + 1) % publication.memberCount();
            assertThatThrownBy(() -> resolve(image, declaration,
                    new PaimonRetainedFileRead.Candidate(other, candidate.descriptor())))
                    .hasMessageContaining("accepted immutable membership");
            var properties = new HashMap<>(declaration.properties());
            properties.put("other-fixture-option", "different");
            var changed = new SourceCatalogDeclaration(declaration.deployment(), declaration.provider(),
                    properties, declaration.allowedTenants());
            assertThatThrownBy(() -> resolve(image, declaration, reader.nativeCandidate(split, changed)))
                    .hasMessageContaining("current retained catalog declaration");
        } finally {
            assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
        }
        assertThatThrownBy(checkpoint::run).hasMessageContaining("Original Meta execution retired");
    }

    private static PaimonRetainedFileRead resolve(PaimonSdkCapture.Image image,
            SourceCatalogDeclaration declaration, PaimonRetainedFileRead.Candidate candidate) {
        if (!candidate.matchesFingerprint(declaration)) throw new SecurityException("Not current retained catalog declaration");
        return new PaimonRetainedFileRead(image.request().accepted(), candidate,
                image.members().get(Math.toIntExact(candidate.ordinal())));
    }

    private static void verifyRange(TaskRequest task, PaimonRetainedFileRead file, Runnable checkpoint,
            PaimonSdkStorageProbe objects) throws Exception {
        var consumed = new AtomicLong();
        var actual = PaimonRetainedWorkerReadFixture.read(task, file, 0, 4, provider -> {
            assertThat(provider).isEqualTo(objects.storageType());
            return objects.provider();
        }, consumed::addAndGet, checkpoint);
        assertThat(actual).containsExactly((byte) 'P', (byte) 'A', (byte) 'R', (byte) '1');
        assertThat(consumed).hasValue(4);
        long tail = file.member().bytes() - 4;
        var footer = PaimonRetainedWorkerReadFixture.read(task, file, tail, 4, provider -> objects.provider(),
                consumed::addAndGet, checkpoint);
        assertThat(footer).containsExactly((byte) 'P', (byte) 'A', (byte) 'R', (byte) '1');
        assertThat(consumed).hasValue(8);
        var storage = task.getWorkerLocalStorageBindings(0);
        var changed = storage.hasS3() ? storage.toBuilder().setS3(storage.getS3().toBuilder().setRegion("other"))
                : storage.toBuilder().setOss(storage.getOss().toBuilder().setRegion("other"));
        assertThatThrownBy(() -> PaimonRetainedWorkerReadFixture.read(task.toBuilder()
                        .setWorkerLocalStorageBindings(0, changed).build(), file, 0, 4,
                provider -> { throw new AssertionError("Unqualified route entered provider"); },
                consumed::addAndGet, checkpoint)).isInstanceOf(RuntimeException.class);
        assertThat(consumed).hasValue(8);
    }

    private static TaskRequest task(ExecutionAnchor anchor, SourceCatalogDeclaration declaration,
            PaimonRetainedFileRead file, ObjectLocation location) {
        var split = file.candidate().descriptor();
        var storage = ObjectStoreExecutionBinding.newBuilder().setCatalog(split.getCatalog())
                .setTenantId(file.publication().root().tenant()).setWarehouseUri(declaration.properties().get("warehouse"));
        var profile = location.profile();
        if (profile.type() == StorageType.S3) {
            storage.setS3(S3ExecutionSettings.newBuilder().setEndpoint(profile.endpoint()).setRegion(profile.region())
                    .setPathStyleAccess(true).setTlsEnabled(true).setAccessKey("fixture").setSecretKey("fixture"));
        } else {
            storage.setOss(OssExecutionSettings.newBuilder().setEndpoint(profile.endpoint()).setRegion(profile.region())
                    .setPathStyleAccess(true).setTlsEnabled(true).setAccessKey("fixture").setSecretKey("fixture"));
        }
        return TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId(anchor.executionId()).setTaskId("qualification")
                        .setControlEpoch(1).setPlanEpoch(1).setFencingToken(anchor.fencingToken())
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                                .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken())))
                .setTaskKind(TaskKind.TASK_KIND_READ)
                .setSecurity(SecurityContext.newBuilder().setTenantId(file.publication().root().tenant())
                        .setPrincipal("alice"))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("retained-worker-proof").setCpuSlots(1)
                        .setNativeMemoryBytes(64L * 1024 * 1024).setObjectStoreReadBytes(file.member().bytes()))
                .setDeadlineEpochMs(anchor.expiresAt().toEpochMilli()).addSplits(split)
                .addWorkerLocalStorageBindings(storage).build();
    }
}
