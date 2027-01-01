package org.pangrova.testing.integration.control.file;

import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.SourcePreparationRequest;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.JournalEventContext;
import org.eclipse.jetty.server.Server;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.persistence.file.api.importing.ExactStagePreparation;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Private Stage tests enroll the actual process identity and seal the same TaskStateEvent as dispatch. */
final class MetaExactIssuer implements AutoCloseable {
    static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"), Instant.EPOCH);
    final MetaFileFixture meta;
    final MetaFileFixture.StageRole role;
    final ManagedFileCapabilityKeyring keys;
    final ObjectLocation destination;
    private final Server host;
    private final WorkerExecutionIdentity actualWorker;
    private final String workerId;
    final int httpPort;
    final int tlsPort;

    record Attempt(MetaExactIssuer authority, StageImportJobStore jobs, ExactStagePreparation store, StageImportManifest manifest,
            ExecutionAnchor owner, StageImportAccess.Request request, StageImportManifest.CopyReceipt receipt) {}
    record IssuedAttempt(Attempt attempt, UUID eventId, TaskAdmissionSealRequest seal, StageResourceGrant grant,
            SourcePreparationRequest command) {}
    record Opened(StageImportManifest manifest, ExecutionAnchor owner) {}

    MetaExactIssuer(Path work, ObjectLocation destination) throws Exception {
        this(work, destination, "worker", WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId(UUID.randomUUID().toString())
                .setIncarnationId(UUID.randomUUID().toString()).build(), 8090, 8092);
    }

    MetaExactIssuer(Path work, ObjectLocation destination, String workerId,
            WorkerExecutionIdentity actualWorker, int httpPort, int tlsPort) throws Exception {
        this(work, destination, workerId, actualWorker, httpPort, tlsPort, 5L << 40);
    }

    MetaExactIssuer(Path work, ObjectLocation destination, String workerId,
            WorkerExecutionIdentity actualWorker, int httpPort, int tlsPort, long maxBytes) throws Exception {
        this.destination = destination;
        this.workerId = workerId;
        this.actualWorker = actualWorker;
        this.httpPort = httpPort;
        this.tlsPort = tlsPort;
        var key = UUID.randomUUID();
        keys = ManagedFileCapabilityKeyring.resolve(key, Map.of(key, key), ignored -> {
            byte[] secret = new byte[32];
            new java.security.SecureRandom().nextBytes(secret);
            try {
                return java.util.Base64.getEncoder().encodeToString(secret);
            } finally {
                java.util.Arrays.fill(secret, (byte) 0);
            }
        });
        host = new Server(0);
        host.start();
        MetaFileFixture deployment = null;
        boolean ready = false;
        try {
            deployment = MetaFileFixture.exactStage(work, workerId, actualWorker.getAdmissionDomainId(),
                    actualWorker.getIncarnationId(), destination.revisionScopeSha256(), httpPort, tlsPort, maxBytes);
            meta = deployment;
            meta.startControlPlane(EmbeddedHttpServerFactory.getPort(host));
            role = meta.exactRole(destination, keys);
            ready = true;
        } finally {
            if (!ready) {
                try {
                    if (deployment != null) deployment.close();
                } finally {
                    keys.close();
                    host.stop();
                }
            }
        }
    }

    StageImportJobStore.Submission submission(String profileName, StageSourceSelection selection) {
        var profiles = meta.profiles();
        var def = new StorageProfile(profileName, StorageType.S3, "test-bucket", "incoming",
                "https://storage.example", "us-east-1", Map.of(), Map.of());
        profiles.createIfAbsent(def);
        var profile = profiles.getCurrentRevision(profileName).orElseThrow();
        assertThat(profile.profile()).isEqualTo(def);
        var stage = meta.spaces().create(new FileSpaceDefinition(FileSpaceType.STAGE, "lake", "raw",
                "incoming_" + UUID.randomUUID().toString().replace("-", ""), true, profileName,
                "s3://test-bucket/incoming", false, "", USER.principal()), false);
        var table = MetaFileFixture.stageTarget();
        var target = new StageImportJobStore.Destination(table.tableId().toString(),
                new StageImportRows.Target("lake", "raw", "events", "file"), table.formatTableUuid(),
                table.catalogIncarnationId(), table.catalogRevision(), 2);
        return new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", stage.id(),
                stage.updatedAt(), profileName, UUID.fromString(profile.incarnationId()), profile.revision(),
                target, destination.revisionScopeSha256(), StagePublicationMode.EXACT_VERSIONED, selection);
    }

    Opened open(String profileName, List<StageImportManifest.Source> sources) {
        var original = submission(profileName, StageSourceSelection.discoverCurrent(
                sources.stream().map(StageImportManifest.Source::relativePath).toList()));
        var jobs = role.jobs();
        jobs.submit(original, USER);
        var owner = acquire(original.executionId());
        for (var source : sources) jobs.discover(original.importId(), source, owner);
        var manifest = jobs.sealDiscovery(original.importId(), owner).manifest().orElseThrow();
        role.publication().seal(manifest, USER, owner);
        return new Opened(manifest, owner);
    }

    ExecutionAnchor acquire(String execution) {
        return meta.anchors().tryAcquire(execution, MetaFileFixture.OWNER, MetaFileFixture.INCARNATION,
                Duration.ofSeconds(120)).orElseThrow();
    }

    IssuedAttempt start(String profile, StageImportManifest.Source source, BlobObjectId content,
            long deadlineWindow, boolean redeem) {
        var opened = open(profile, List.of(source));
        return issue(opened.manifest(), opened.owner(), source, content, deadlineWindow, redeem);
    }

    IssuedAttempt issue(StageImportManifest manifest, ExecutionAnchor owner,
            StageImportManifest.Source original, BlobObjectId content, long deadlineWindow, boolean redeem) {
        long deadline = System.currentTimeMillis() + deadlineWindow;
        String task = "stage-source-" + UUID.randomUUID();
        String domain = actualWorker.getAdmissionDomainId();
        String incarnation = actualWorker.getIncarnationId();
        String source = original.sha256();
        var scope = new StageImportSourceHttp.Scope("tenant", "alice", manifest.importId(), manifest.sha256(),
                source, manifest.executionId(), task, workerId, domain, incarnation, owner.ownerId(),
                owner.ownerIncarnation(), owner.fencingToken(), meta.epoch(), deadline, StagePublicationMode.EXACT_VERSIONED, false);
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(manifest.executionId()).setTaskId(task)
                .setPlanEpoch(1).setFencingToken((1L << 32) | 1L).setControlEpoch(meta.epoch())
                .setWorkerExecutionIdentity(actualWorker)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()));
        long bytes = content.size();
        var command = SourcePreparationRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice"))
                .setSourceCommandSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(HexFormat.of().parseHex(scope.commandSha256()))))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId(task + ":prepare").setCpuSlots(1)
                        .setJvmHeapBytes(StageImportManifest.preparationHeapBytes(bytes, false))
                        .setObjectStoreReadBytes(bytes * 2).setObjectStoreWriteBytes(bytes).setSpillBytes(bytes))
                .setDeadlineEpochMs(deadline).build();
        var checksum = ProtocolChecksums.sha256(command.toByteArray());
        var seal = TaskAdmissionSealRequest.newBuilder().setProtocol(command.getProtocol()).setAttempt(command.getAttempt())
                .setDeadlineEpochMs(deadline).setCanonicalRequestChecksum(checksum).build();
        CanonicalTaskAdmissionSeals.validate(seal, task);
        var context = JournalEventContext.create(System.currentTimeMillis(), owner.ownerId());
        var event = new TaskStateEvent(context, manifest.executionId(), task, workerId, "SCHEDULED", 0, 0,
                new TaskIssuance("localhost", httpPort, owner.ownerIncarnation(), owner.fencingToken(), seal.toByteArray()));
        var stageAttempt = new StageImportAccess.Attempt(manifest.executionId(), task, workerId, domain, incarnation,
                owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), meta.epoch(), deadline,
                HexFormat.of().formatHex(checksum.getDigest().toByteArray()), StagePublicationMode.EXACT_VERSIONED);
        var request = new StageImportAccess.Request(manifest.importId(), manifest.sha256(), source, stageAttempt,
                role.journal().reserve(manifest, original, stageAttempt, event, tlsPort, USER, owner));
        if (redeem) role.tickets().redeem(request, USER, owner);
        var receipt = new StageImportManifest.CopyReceipt(source, content, manifest.backendSha256(),
                "application/octet-stream");
        return new IssuedAttempt(new Attempt(this, role.jobs(), role.publication(), manifest, owner, request, receipt),
                context.eventId(), seal, command.getResourceGrant(), command);
    }

    org.pangrova.coordinator.file.importing.StageImportJobService.Ownership ownership() {
        return new org.pangrova.coordinator.file.importing.StageImportJobService.Ownership() {
            @Override public java.util.Optional<ExecutionAnchor> acquire(String id) {
                return meta.anchors().current(id).or(() -> java.util.Optional.of(MetaExactIssuer.this.acquire(id)));
            }
            @Override public boolean release(ExecutionAnchor anchor) { return meta.anchors().yield(anchor); }
        };
    }

    private volatile ExecutionAnchor replacement;

    ExecutionAnchor replace(Attempt attempt) {
        assertThat(meta.anchors().yield(attempt.owner())).isTrue();
        replacement = acquire(attempt.owner().executionId());
        assertThat(replacement.fencingToken()).isGreaterThan(attempt.owner().fencingToken());
        return replacement;
    }

    ExecutionAnchor reader(Attempt attempt) {
        return replacement == null ? attempt.owner() : replacement;
    }

    MetaFileFixture.Producer producer(Attempt attempt) {
        return MetaFileFixture.producer(role, attempt.request(), USER, attempt.owner(),
                () -> replacement == null ? attempt.owner() : replacement);
    }

    MetaFileFixture.ReservationStatus status(Attempt attempt) {
        return status(attempt, attempt.owner());
    }

    MetaFileFixture.ReservationStatus status(Attempt attempt, ExecutionAnchor anchor) {
        var manifest = attempt.manifest();
        int ordinal = manifest.sources().indexOf(manifest.requireSource(attempt.request().sourceSha256()));
        return meta.exactStatus(destination, manifest.importId(), ordinal, anchor).orElseThrow();
    }

    @Override
    public void close() throws Exception {
        try {
            meta.close();
        } finally {
            keys.close();
            host.stop();
        }
    }
}
