package org.pangrova.server.meta.backup;

import com.google.protobuf.ByteString;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.MetaBackupAuthorityClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAck;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAdmitRequest;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAuthorityRequest;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionReadback;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionReconcile;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionReconciled;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionStart;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.MetaBackupAdmitPutRequest;
import org.pangrova.protocol.meta.v1.MetaBackupAuthorityRequest;
import org.pangrova.protocol.meta.v1.MetaBackupDataChunk;
import org.pangrova.protocol.meta.v1.MetaBackupCapturedReadUse;
import org.pangrova.protocol.meta.v1.MetaBackupCapturedReadFrame;
import org.pangrova.protocol.meta.v1.MetaBackupCapturedReadHeader;
import org.pangrova.protocol.meta.v1.MetaBackupArchiveSlotKind;
import org.pangrova.protocol.meta.v1.MetaBackupObjectRevision;
import org.pangrova.protocol.meta.v1.MetaBackupObjectTarget;
import org.pangrova.protocol.meta.v1.MetaBackupOwner;
import org.pangrova.protocol.meta.v1.MetaBackupPreflightRequest;
import org.pangrova.protocol.meta.v1.MetaBackupPreflightResponse;
import org.pangrova.protocol.meta.v1.MetaBackupProviderServiceGrpc;
import org.pangrova.protocol.meta.v1.MetaBackupPutAck;
import org.pangrova.protocol.meta.v1.MetaBackupPutFrame;
import org.pangrova.protocol.meta.v1.MetaBackupReadClaim;
import org.pangrova.protocol.meta.v1.MetaBackupReadEnd;
import org.pangrova.protocol.meta.v1.MetaBackupReadFrame;
import org.pangrova.protocol.meta.v1.MetaBackupSlotClaim;
import org.pangrova.protocol.meta.v1.MetaBackupStartedClaim;
import org.pangrova.protocol.meta.v1.MetaBackupVerifyRequest;
import org.pangrova.protocol.meta.v1.MetaBackupVerifyResponse;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** The dedicated exact provider transfer RPCs; only the original root owns durable admission/receipts. */
final class MetaBackupProviderService {
    private static final int CONTROL_BYTES = 32 * 1024;
    static final int FRAME_BYTES = 96 * 1024;
    private static final int MAX_RANGE_BYTES = 1024 * 1024;
    static final int MAX_INBOUND_BYTES = FRAME_BYTES;
    private static final int DATA_BYTES = 64 * 1024;
    private static final int NANOS_PER_SECOND = 1_000_000_000;
    private final org.pangrova.server.meta.backup.MetaBackupObjectProvider provider;
    private final BackupProviderRoutes captured;
    private final MetaBackupAuthorityClient authority;
    private final ByteString providerLeaf;
    private final Path staging;
    private final Duration cap;
    private final long maxCapturedWitnessBytes;
    private final long maxOriginalIntentBytes;
    private final Semaphore operations;
    private final AtomicBoolean spoolFailed = new AtomicBoolean();
    private final ExecutorService executor;
    private final ScheduledExecutorService cancellation;

    MetaBackupProviderService(org.pangrova.server.meta.backup.MetaBackupObjectProvider provider,
            BackupProviderRoutes captured, MetaBackupAuthorityClient authority, ByteString providerLeaf,
            Path staging, Duration cap, int maxOperations, long maxCapturedWitnessBytes, long maxOriginalIntentBytes,
            ExecutorService executor, ScheduledExecutorService cancellation) {
        this.provider = Objects.requireNonNull(provider);
        this.captured = Objects.requireNonNull(captured);
        captured.requirePrimary(provider);
        this.authority = Objects.requireNonNull(authority);
        this.providerLeaf = digest(providerLeaf);
        if (cap.isZero() || cap.isNegative() || maxOperations <= 0 || maxCapturedWitnessBytes <= 0
                || maxCapturedWitnessBytes > MetaBackupAuthorityClient.MAX_CAPTURED_WITNESS_BYTES
                || maxOriginalIntentBytes <= 0
                || maxOriginalIntentBytes > MetaBackupAuthorityClient.MAX_ORIGINAL_INTENT_BYTES) {
            throw new IllegalArgumentException("Invalid exact backup service admission configuration");
        }
        this.staging = Objects.requireNonNull(staging);
        this.cap = cap;
        this.maxCapturedWitnessBytes = maxCapturedWitnessBytes;
        this.maxOriginalIntentBytes = maxOriginalIntentBytes;
        this.operations = new Semaphore(maxOperations);
        this.executor = Objects.requireNonNull(executor);
        this.cancellation = Objects.requireNonNull(cancellation);
    }

    ServerServiceDefinition bind() {
        return ServerServiceDefinition.builder(MetaBackupProviderServiceGrpc.SERVICE_NAME)
                .addMethod(MetaWireCodec.boundedRequest(MetaBackupProviderServiceGrpc.getPreflightBackupTargetMethod(),
                        MetaBackupPreflightRequest.parser(), CONTROL_BYTES),
                        ServerCalls.asyncUnaryCall(this::preflight))
                .addMethod(MetaWireCodec.boundedRequest(MetaBackupProviderServiceGrpc.getPutReservedBackupMethod(),
                        MetaBackupPutFrame.parser(), FRAME_BYTES), ServerCalls.asyncClientStreamingCall(this::put))
                .addMethod(MetaWireCodec.boundedRequest(MetaBackupProviderServiceGrpc.getVerifyReservedBackupMethod(),
                        MetaBackupVerifyRequest.parser(), CONTROL_BYTES), ServerCalls.asyncUnaryCall(this::verify))
                .addMethod(MetaWireCodec.boundedRequest(MetaBackupProviderServiceGrpc.getReadExactBackupRangeMethod(),
                        MetaBackupReadClaim.parser(), CONTROL_BYTES), ServerCalls.asyncServerStreamingCall(this::read))
                .addMethod(MetaWireCodec.boundedRequest(
                        MetaBackupProviderServiceGrpc.getReadCapturedArchiveRangeMethod(),
                        MetaBackupCapturedReadFrame.parser(), FRAME_BYTES),
                        ServerCalls.asyncBidiStreamingCall(this::readCaptured))
                .addMethod(MetaWireCodec.boundedRequest(
                        MetaBackupProviderServiceGrpc.getExtendExactCoverageRetentionMethod(),
                        MetaCoverageExtensionStart.parser(), CONTROL_BYTES),
                        ServerCalls.asyncUnaryCall(this::extendCoverage))
                .addMethod(MetaWireCodec.boundedRequest(
                        MetaBackupProviderServiceGrpc.getReconcileExactCoverageRetentionMethod(),
                        MetaCoverageExtensionReconcile.parser(), CONTROL_BYTES),
                        ServerCalls.asyncUnaryCall(this::reconcileCoverage))
                .build();
    }

    private void preflight(MetaBackupPreflightRequest request, StreamObserver<MetaBackupPreflightResponse> out) {
        final ByteString leaf;
        final MetaCallDeadline deadline;
        final MetaBackupObjectProvider selectedProvider;
        try {
            leaf = MetaBackupPeer.originalLeaf();
            requireClaim(request.getClaim(), leaf);
            deadline = deadline(request.getClaim().getAbsoluteDeadline());
            selectedProvider = selectWrite(request.getClaim());
        } catch (RuntimeException failure) {
            out.onError(error(failure));
            return;
        }
        run(out, () -> {
            authority.read(MetaBackupAuthorityRequest.newBuilder()
                    .setOriginalPeerCertificateSha256(leaf).setPreflight(request).build(), deadline);
            var retention = selectedProvider.preflightRetention(target(request.getClaim().getTarget()),
                    instant(request.getClaim().getRequiredThrough()), instant(request.getClaim().getAbsoluteDeadline()),
                    deadline);
            var observation = authority.read(MetaBackupAuthorityRequest.newBuilder()
                    .setOriginalPeerCertificateSha256(leaf).setPreflight(request).build(), deadline);
            deadline.requireLive();
            out.onNext(MetaBackupPreflightResponse.newBuilder().setClaim(request.getClaim())
                    .setObservedApplied(observation.getObservedApplied())
                    .setObservedAt(at(retention.observation().observedAt()))
                    .setDefaultComplianceThrough(at(retention.observation().availableThrough())).build());
        });
    }

    private StreamObserver<MetaBackupPutFrame> put(StreamObserver<MetaBackupPutAck> out) {
        final ByteString leaf;
        try {
            leaf = MetaBackupPeer.originalLeaf();
        } catch (RuntimeException failure) {
            out.onError(error(failure));
            return discardedPut();
        }
        if (spoolFailed.get() || !operations.tryAcquire()) {
            out.onError(Status.RESOURCE_EXHAUSTED.asRuntimeException());
            return discardedPut();
        }
        final PutSession session;
        try {
            session = new PutSession(leaf, (ServerCallStreamObserver<MetaBackupPutAck>) out);
        } catch (RuntimeException failure) {
            operations.release();
            out.onError(error(failure));
            return discardedPut();
        }
        try {
            session.start();
            return session;
        } catch (RuntimeException failure) {
            session.fail(failure);
            return discardedPut();
        }
    }

    private static StreamObserver<MetaBackupPutFrame> discardedPut() {
        return new StreamObserver<>() {
            @Override public void onNext(MetaBackupPutFrame ignored) {}
            @Override public void onError(Throwable ignored) {}
            @Override public void onCompleted() {}
        };
    }

    private final class PutSession implements StreamObserver<MetaBackupPutFrame> {
        private record Upload(MetaBackupStartedClaim started, MetaBackupObjectProvider selected, Path file) {}

        private final ByteString leaf;
        private final ServerCallStreamObserver<MetaBackupPutAck> out;
        private final MessageDigest content = Sha256Digests.sha256();
        private final MetaCallDeadline deadline = MetaCallDeadline.start(Instant.now().plus(cap), cap);
        private ScheduledFuture<?> timeout;
        private Upload upload;
        private OutputStream staged;
        private long bytes;
        // A root preview or submitted worker keeps the permit until its actual return.
        private boolean inFlight;
        private boolean stopped;
        private boolean released;

        PutSession(ByteString leaf, ServerCallStreamObserver<MetaBackupPutAck> out) {
            this.leaf = leaf;
            this.out = out;
        }

        private synchronized void start() {
            timeout = cancellation.schedule(this::expire, deadline.remainingNanos(), TimeUnit.NANOSECONDS);
            out.setOnCancelHandler(this::cancel);
        }

        @Override public void onNext(MetaBackupPutFrame frame) {
            try {
                synchronized (this) {
                    if (stopped || inFlight) return;
                    requireLive();
                    if (upload != null) {
                        append(frame);
                        return;
                    }
                    if (!frame.hasHeader() || !frame.getHeader().hasStarted()) {
                        throw new IllegalArgumentException("Backup PUT must start with the exact original header");
                    }
                    inFlight = true;
                }
                openSpool(frame.getHeader().getStarted());
            } catch (IOException | RuntimeException failure) {
                fail(failure);
            }
        }

        private void openSpool(MetaBackupStartedClaim started) throws IOException {
            try {
                requireClaim(started.getClaim(), leaf);
                var selected = selectWrite(started.getClaim());
                deadline.limit(instant(started.getClaim().getAbsoluteDeadline()));
                // Preview is read-only. Neither it nor the SDK runs under the session lock.
                requireLive();
                preview(started);
                synchronized (this) {
                    requireLive();
                    timeout.cancel(false);
                    timeout = cancellation.schedule(this::expire, deadline.remainingNanos(), TimeUnit.NANOSECONDS);
                    upload = new Upload(started, selected, Files.createTempFile(staging, "meta-backup-", ".spool"));
                    staged = Files.newOutputStream(upload.file());
                }
            } finally {
                synchronized (this) {
                    inFlight = false;
                    if (stopped) release();
                }
            }
        }

        private synchronized void append(MetaBackupPutFrame frame) throws IOException {
            if (!frame.hasChunk()) throw new IllegalArgumentException("Duplicate backup PUT header");
            var chunk = frame.getChunk();
            long size = upload.started().getClaim().getTarget().getSizeBytes();
            int length = chunk.getData().size();
            if (!chunk.hasOffset() || chunk.getOffset() != bytes || length <= 0 || length > DATA_BYTES
                    || length > size - bytes) {
                throw new IllegalArgumentException("Noncontiguous bounded backup PUT chunk");
            }
            for (var buffer : chunk.getData().asReadOnlyByteBufferList()) content.update(buffer);
            chunk.getData().writeTo(staged);
            bytes += length;
        }

        @Override public void onCompleted() {
            try {
                final Upload ready;
                synchronized (this) {
                    if (stopped || inFlight) return;
                    if (upload == null || bytes != upload.started().getClaim().getTarget().getSizeBytes()
                            || !MessageDigest.isEqual(content.digest(), upload.started().getClaim().getTarget()
                                    .getContentSha256().toByteArray())) {
                        throw new IllegalArgumentException("Staged backup length or whole digest mismatch");
                    }
                    staged.close();
                    staged = null;
                    requireLive();
                    ready = upload;
                    inFlight = true;
                }
                executor.execute(() -> submit(ready));
            } catch (IOException | RuntimeException failure) {
                synchronized (this) {
                    inFlight = false;
                    fail(failure);
                }
            }
        }

        private void submit(Upload ready) {
            try {
                requireLive();
                var started = ready.started();
                var observation = preview(started);
                requireLive();
                var current = observation.getPreview();
                var retention = ready.selected().preflightRetention(target(started.getClaim().getTarget()),
                        instant(started.getClaim().getRequiredThrough()),
                        instant(started.getClaim().getAbsoluteDeadline()), deadline);
                var request = MetaBackupAdmitPutRequest.newBuilder().setStarted(started)
                        .setOriginalPeerCertificateSha256(leaf).setClaimId(current.getClaimId())
                        .setProviderEnrollmentRevision(current.getProviderEnrollmentRevision()).build();
                requireLive();
                var admitted = authority.admit(request, observation, providerLeaf, deadline);
                requireLive();
                try (var input = Files.newInputStream(ready.file())) {
                    requireLive();
                    var original = ready.selected().putAdmitted(target(started.getClaim().getTarget()), input,
                            retention, deadline);
                    var version = MetaBackupObjectRevision.newBuilder().setTarget(started.getClaim().getTarget())
                            .setVersionId(original.versionId());
                    deadline.requireLive();
                    publish(MetaBackupPutAck.newBuilder().setStarted(started)
                            .setAdmission(admitted.getAdmission()).setOriginal(version).build());
                }
            } catch (IOException | RuntimeException failure) {
                fail(failure);
            } finally {
                release();
            }
        }

        private org.pangrova.protocol.meta.v1.MetaBackupAuthorityObservation preview(MetaBackupStartedClaim started) {
            var observation = authority.read(MetaBackupAuthorityRequest.newBuilder()
                    .setOriginalPeerCertificateSha256(leaf).setPreviewPut(started).build(), deadline);
            if (!MessageDigest.isEqual(observation.getPreview().getProviderCertificateSha256().toByteArray(),
                    providerLeaf.toByteArray())) {
                throw Status.PERMISSION_DENIED.asRuntimeException();
            }
            return observation;
        }

        private synchronized void requireLive() {
            if (stopped || out.isCancelled()) throw Status.CANCELLED.asRuntimeException();
            deadline.requireLive();
        }

        private synchronized void publish(MetaBackupPutAck ack) {
            requireLive();
            stopped = true;
            out.onNext(ack);
            out.onCompleted();
        }

        private void expire() { fail(Status.DEADLINE_EXCEEDED.asRuntimeException()); }

        @Override public void onError(Throwable failure) { cancel(); }

        private synchronized void cancel() {
            stopped = true;
            if (!inFlight) release();
        }

        private synchronized void fail(Throwable failure) {
            try {
                boolean publish = !stopped && !out.isCancelled();
                stopped = true;
                if (publish) out.onError(error(failure));
            } finally {
                if (!inFlight) release();
            }
        }

        private synchronized void release() {
            if (released) return;
            released = true;
            if (timeout != null) timeout.cancel(false);
            try {
                if (staged != null) staged.close();
            } catch (IOException failure) {
                spoolFailed.set(true);
            } finally {
                try {
                    if (upload != null) Files.deleteIfExists(upload.file());
                } catch (IOException failure) {
                    // Stop allocating new spool files instead of silently leaking the bounded capacity.
                    spoolFailed.set(true);
                } finally {
                    operations.release();
                }
            }
        }
    }

    private void verify(MetaBackupVerifyRequest request, StreamObserver<MetaBackupVerifyResponse> out) {
        final ByteString leaf;
        final MetaBackupSlotClaim claim;
        final MetaCallDeadline deadline;
        final MetaBackupObjectProvider selectedProvider;
        try {
            leaf = MetaBackupPeer.originalLeaf();
            claim = request.getStarted().getClaim();
            requireClaim(claim);
            // A later exact current owner may verify a known original acknowledgement.
            // The START and admission remain immutable, never relabel or re-PUT the old object.
            if (!request.hasCurrentOwner()) throw new IllegalArgumentException("Missing current verification owner");
            requireOwner(request.getCurrentOwner(), leaf);
            // Root backup obligations are frozen. Ordinary terminal receipt/index
            // protection can advance while a known ACK awaits read-only verification.
            // The reverse root independently proves the exact currently required max.
            if (!request.hasRequiredThrough()
                    || (ordinary(claim)
                    ? instant(request.getRequiredThrough()).isBefore(instant(claim.getRequiredThrough()))
                    : !request.getRequiredThrough().equals(claim.getRequiredThrough()))) {
                throw new IllegalArgumentException("Verification horizon violates frozen original START");
            }
            if (!request.getOriginal().getTarget().equals(claim.getTarget())) {
                throw new IllegalArgumentException("Original ACK target differs from backup start");
            }
            if (!request.hasAbsoluteDeadline()) {
                throw new IllegalArgumentException("Missing current immutable-ACK verification deadline");
            }
            deadline = deadline(request.getAbsoluteDeadline());
            selectedProvider = ordinary(claim)
                    ? captured.selectOrdinaryVerification(revision(request.getOriginal())) : provider;
        } catch (RuntimeException failure) {
            out.onError(error(failure));
            return;
        }
        run(out, () -> {
            var proof = MetaBackupAuthorityRequest.newBuilder().setOriginalPeerCertificateSha256(leaf)
                    .setVerify(request).build();
            authority.read(proof, deadline);
            var verified = selectedProvider.verifyAcknowledged(revision(request.getOriginal()),
                    hex(claim.getTarget().getContentSha256()), instant(request.getRequiredThrough()), deadline);
            authority.read(proof, deadline);
            deadline.requireLive();
            out.onNext(MetaBackupVerifyResponse.newBuilder().setRequest(request)
                    .setObservedContentSha256(ByteString.copyFrom(HexFormat.of().parseHex(verified.sha256())))
                    .setObservedAt(at(verified.observedAt()))
                    .setRetainedThrough(at(verified.retainedThrough())).build());
        });
    }

    private void extendCoverage(MetaCoverageExtensionStart start, StreamObserver<MetaCoverageExtensionAck> out) {
        final ByteString leaf;
        final ExactObjectRevision original;
        final BackupProviderRoutes.CoverageAccess selected;
        final MetaCallDeadline deadline;
        try {
            leaf = MetaBackupPeer.originalLeaf();
            requireOwner(start.getOriginalOwner(), leaf);
            original = coverageOriginal(start);
            deadline = deadline(start.getAbsoluteDeadline());
            selected = captured.selectCoverageExtension(original);
        } catch (RuntimeException failure) {
            out.onError(error(failure));
            return;
        }
        run(out, () -> {
            var proof = MetaCoverageExtensionAuthorityRequest.newBuilder()
                    .setOriginalPeerCertificateSha256(leaf).setPreviewStarted(start).build();
            var observation = authority.readCoverage(proof, providerLeaf, deadline);
            var preview = observation.getPreviewStarted();
            var admitted = authority.admitCoverage(MetaCoverageExtensionAdmitRequest.newBuilder()
                    .setOriginalPeerCertificateSha256(leaf).setOriginalStart(start).setClaimId(preview.getClaimId())
                    .setProviderEnrollmentRevision(preview.getProviderEnrollmentRevision()).build(),
                    observation, providerLeaf, deadline);
            // Only this direct known CAS can enter physical extension. Reconcile is read-only,
            // including when a later owner observes an unknown original provider acknowledgement.
            var reconcile = MetaCoverageExtensionReconcile.newBuilder().setOriginalStart(start)
                    .setOriginalAdmission(admitted.getAdmission())
                    .setExpectedCurrentProgressSha256(admitted.getAdmittedProgressSha256())
                    .setCurrentOwner(start.getOriginalOwner()).setAbsoluteDeadline(start.getAbsoluteDeadline()).build();
            var current = MetaCoverageExtensionAuthorityRequest.newBuilder()
                    .setOriginalPeerCertificateSha256(leaf).setReconcileAdmitted(reconcile).build();
            requireAdmittedProvider(current, deadline);
            var verified = selected.extend(original, hex(start.getOriginal().getTarget().getContentSha256()),
                    instant(start.getPriorRetainedThrough()), instant(start.getRequiredThrough()), deadline);
            requireAdmittedProvider(current, deadline);
            deadline.requireLive();
            out.onNext(MetaCoverageExtensionAck.newBuilder().setOriginalStart(start)
                    .setAdmission(admitted.getAdmission())
                    .setAdmittedProgressSha256(admitted.getAdmittedProgressSha256())
                    .setReadback(coverageReadback(start, verified)).build());
        });
    }

    // Only the known admission can authorize this one extension. A successor
    // can independently reconcile an earlier admission, never use it to write.
    private void requireAdmittedProvider(MetaCoverageExtensionAuthorityRequest current, MetaCallDeadline deadline) {
        var original = current.getReconcileAdmitted().getOriginalAdmission().getProviderAdmission();
        var observed = authority.readCoverage(current, providerLeaf, deadline).getCurrentReadOnlyObserver();
        if (!observed.getCertificateSha256().equals(original.getProviderCertificateSha256())
                || observed.getEnrollmentRevision() != original.getProviderEnrollmentRevision()
                || !observed.getEnrollmentSha256().equals(original.getProviderEnrollmentSha256())
                || !observed.getPermanentProcessSha256().equals(original.getPermanentProcessSha256())) {
            throw Status.PERMISSION_DENIED.withDescription("Coverage provider no longer owns the original admission")
                    .asRuntimeException();
        }
    }

    private void reconcileCoverage(MetaCoverageExtensionReconcile request,
            StreamObserver<MetaCoverageExtensionReconciled> out) {
        final ByteString leaf;
        final ExactObjectRevision original;
        final BackupProviderRoutes.CoverageAccess selected;
        final MetaCallDeadline deadline;
        try {
            leaf = MetaBackupPeer.originalLeaf();
            requireOwner(request.getCurrentOwner(), leaf);
            original = coverageOriginal(request.getOriginalStart());
            deadline = deadline(request.getAbsoluteDeadline());
            selected = captured.selectCoverageExtension(original);
        } catch (RuntimeException failure) {
            out.onError(error(failure));
            return;
        }
        run(out, () -> {
            var start = request.getOriginalStart();
            var proof = MetaCoverageExtensionAuthorityRequest.newBuilder()
                    .setOriginalPeerCertificateSha256(leaf).setReconcileAdmitted(request).build();
            authority.readCoverage(proof, providerLeaf, deadline);
            Instant prior = instant(start.getPriorRetainedThrough());
            Instant required = instant(start.getRequiredThrough());
            var verified = selected.reconcile(original, hex(start.getOriginal().getTarget().getContentSha256()),
                    prior.isAfter(required) ? prior : required, deadline);
            authority.readCoverage(proof, providerLeaf, deadline);
            deadline.requireLive();
            out.onNext(MetaCoverageExtensionReconciled.newBuilder().setRequest(request)
                    .setReadback(coverageReadback(start, verified)).build());
        });
    }

    private static ExactObjectRevision coverageOriginal(MetaCoverageExtensionStart start) {
        if (!start.hasScopeRoute() || !start.hasStartedAt() || !start.hasOriginal() || !start.hasOriginalOwner()
                || !start.hasAbsoluteDeadline() || !start.hasPriorObservedAt() || !start.hasPriorRequiredThrough()
                || !start.hasPriorRetainedThrough() || !start.hasRequiredThrough()
                || start.getSlotValue() != 1 && start.getSlotValue() != 2) {
            throw new IllegalArgumentException("Missing exact coverage extension START");
        }
        digest(start.getExpectedProgressSha256());
        Instant observed = instant(start.getPriorObservedAt());
        Instant prior = instant(start.getPriorRequiredThrough());
        Instant retained = instant(start.getPriorRetainedThrough());
        Instant required = instant(start.getRequiredThrough());
        if (!retained.isAfter(observed) || retained.isBefore(prior) || !required.isAfter(prior)) {
            throw new IllegalArgumentException("Invalid exact prior and next coverage retention");
        }
        return revision(start.getOriginal());
    }

    private static MetaCoverageExtensionReadback coverageReadback(MetaCoverageExtensionStart start,
            MetaBackupObjectProvider.Verification proof) {
        return MetaCoverageExtensionReadback.newBuilder().setOriginal(start.getOriginal())
                .setObservedContentSha256(ByteString.copyFrom(HexFormat.of().parseHex(proof.sha256())))
                .setObservedAt(at(proof.observedAt())).setRetainedThrough(at(proof.retainedThrough())).build();
    }

    private void read(MetaBackupReadClaim request, StreamObserver<MetaBackupReadFrame> output) {
        final MetaBackupAuthorityRequest proof;
        final ReadGate gate;
        final MetaCallDeadline deadline;
        final ExactObjectRevision original;
        final ServerCallStreamObserver<MetaBackupReadFrame> out;
        try {
            var leaf = MetaBackupPeer.originalLeaf();
            out = (ServerCallStreamObserver<MetaBackupReadFrame>) output;
            deadline = deadline(request.getAbsoluteDeadline());
            original = validateRead(request, false);
            provider.preflightRead(original);
            proof = MetaBackupAuthorityRequest.newBuilder().setOriginalPeerCertificateSha256(leaf)
                    .setRead(request).build();
            gate = new ReadGate(out);
            out.setOnCancelHandler(gate::cancel);
            out.setOnReadyHandler(gate::signal);
        } catch (RuntimeException failure) {
            output.onError(error(failure));
            return;
        }
        run(out, () -> transfer(request, original, null, false, out::onNext, gate, deadline,
                () -> authority.read(proof, deadline)));
    }

    private static ExactObjectRevision validateRead(MetaBackupReadClaim request, boolean capturedMethod) {
        if (request.hasCoverageCurrentWitness() || request.hasReceiptIndexPathWitness()
                || request.hasReceiptAdmissionWitness()) {
            if (!request.getCanonicalSnapshotManifestSha256().isEmpty()) {
                throw new IllegalArgumentException("Current coverage witness is not a prior snapshot manifest");
            }
        } else {
            digest(request.getCanonicalSnapshotManifestSha256());
        }
        if (!request.hasRoute() || !request.hasOriginal() || !request.hasOffset() || !request.hasLength()
                || !request.hasRequiredThrough() || !request.hasAbsoluteDeadline()) {
            throw new IllegalArgumentException("Missing exact backup read identity or range");
        }
        boolean fixed = fixedRetentionOnly(request, capturedMethod);
        if (fixed ? request.getOffset() != 0 || request.getLength() != 0
                : request.getOffset() < 0 || request.getLength() <= 0
                        || !capturedMethod && request.getLength() > MAX_RANGE_BYTES) {
            throw new IllegalArgumentException("Invalid exact backup range or retention-only read");
        }
        var original = revision(request.getOriginal());
        if (request.hasReceiptIndexPathWitness()
                && (request.getOffset() != 0 || request.getLength() != original.sizeBytes())) {
            throw new IllegalArgumentException("Receipt index path requires the whole exact index page");
        }
        if (request.getOffset() > original.sizeBytes()
                || request.getLength() > original.sizeBytes() - request.getOffset()) {
            throw new IllegalArgumentException("Backup read exceeds its exact immutable object");
        }
        return original;
    }

    private void transfer(MetaBackupReadClaim request, ExactObjectRevision original,
            BackupProviderRoutes.ReadAccess selected, boolean fixed,
            Consumer<MetaBackupReadFrame> publish, ReadGate gate, MetaCallDeadline deadline,
            Operation requireAuthority) throws IOException {
        gate.requireLive(deadline);
        requireAuthority.run();
        gate.requireLive(deadline);
        MetaBackupObjectProvider.ChunkConsumer chunks = (offset, data, length) -> {
            gate.ready(deadline);
            publish.accept(MetaBackupReadFrame.newBuilder().setChunk(MetaBackupDataChunk.newBuilder()
                    .setOffset(offset).setData(ByteString.copyFrom(data, 0, length))).build());
        };
        var requiredThrough = instant(request.getRequiredThrough());
        var verified = selected == null
                ? provider.readRetained(original, request.getOffset(), request.getLength(), requiredThrough,
                        deadline, gate::opened, chunks)
                : fixed ? selected.fixed(original, requiredThrough, deadline)
                        : selected.range(original, request.getOffset(), request.getLength(), requiredThrough,
                                deadline, gate::opened, chunks);
        gate.requireLive(deadline);
        requireAuthority.run();
        gate.ready(deadline);
        publish.accept(MetaBackupReadFrame.newBuilder().setEnd(MetaBackupReadEnd.newBuilder()
                .setNextOffset(Math.addExact(request.getOffset(), request.getLength()))
                .setBytesRead(request.getLength()).setRangeSha256(ByteString.copyFrom(
                        HexFormat.of().parseHex(verified.sha256())))
                .setObservedAt(at(verified.observedAt())).setRetainedThrough(at(verified.retainedThrough()))).build());
    }

    private StreamObserver<MetaBackupCapturedReadFrame> readCaptured(StreamObserver<MetaBackupReadFrame> output) {
        final ByteString leaf;
        try {
            leaf = MetaBackupPeer.originalLeaf();
        } catch (RuntimeException failure) {
            output.onError(error(failure));
            return discardedCaptured();
        }
        if (spoolFailed.get() || !operations.tryAcquire()) {
            output.onError(Status.RESOURCE_EXHAUSTED.asRuntimeException());
            return discardedCaptured();
        }
        final CapturedReadSession session;
        try {
            session = new CapturedReadSession(leaf, (ServerCallStreamObserver<MetaBackupReadFrame>) output);
        } catch (RuntimeException failure) {
            operations.release();
            output.onError(error(failure));
            return discardedCaptured();
        }
        try {
            session.start();
            return session;
        } catch (RuntimeException failure) {
            session.fail(failure);
            return discardedCaptured();
        }
    }

    private static StreamObserver<MetaBackupCapturedReadFrame> discardedCaptured() {
        return new StreamObserver<>() {
            @Override public void onNext(MetaBackupCapturedReadFrame ignored) {}
            @Override public void onError(Throwable ignored) {}
            @Override public void onCompleted() {}
        };
    }

    private final class CapturedReadSession implements StreamObserver<MetaBackupCapturedReadFrame> {
        private record CapturedTransfer(MetaBackupCapturedReadHeader header, ExactObjectRevision original,
                BackupProviderRoutes.ReadAccess selected, Path file, Path intentFile) {}

        private final ByteString leaf;
        private final ServerCallStreamObserver<MetaBackupReadFrame> out;
        private final ReadGate gate;
        private final MetaCallDeadline deadline = MetaCallDeadline.start(Instant.now().plus(cap), cap);
        private final MessageDigest witness = Sha256Digests.sha256();
        private final MessageDigest intent = Sha256Digests.sha256();
        private MetaBackupCapturedReadHeader header;
        private ExactObjectRevision original;
        private BackupProviderRoutes.ReadAccess selected;
        private Path file;
        private OutputStream staged;
        private Path intentFile;
        private OutputStream stagedIntent;
        private ScheduledFuture<?> timeout;
        private long received;
        private long receivedIntent;
        private boolean stopped;
        private boolean inFlight;
        private boolean released;

        CapturedReadSession(ByteString leaf, ServerCallStreamObserver<MetaBackupReadFrame> out) {
            this.leaf = leaf;
            this.out = out;
            gate = new ReadGate(out);
        }

        synchronized void start() {
            timeout = cancellation.schedule(this::expire, deadline.remainingNanos(), TimeUnit.NANOSECONDS);
            out.disableAutoRequest();
            out.setOnCancelHandler(this::cancel);
            out.setOnReadyHandler(gate::signal);
            out.request(1);
        }

        @Override public void onNext(MetaBackupCapturedReadFrame frame) {
            try {
                synchronized (this) {
                    if (stopped || inFlight) return;
                    requireLive();
                    if (header != null) {
                        append(frame);
                        out.request(1);
                        return;
                    }
                    if (!frame.hasHeader()) throw new IllegalArgumentException("Missing captured stream header");
                    inFlight = true;
                }
                try {
                    acceptHeader(frame.getHeader());
                } finally {
                    synchronized (this) {
                        inFlight = false;
                        if (stopped) release();
                    }
                }
                synchronized (this) {
                    requireLive();
                    out.request(1);
                }
            } catch (IOException | RuntimeException failure) {
                fail(failure);
            }
        }

        private synchronized void append(MetaBackupCapturedReadFrame frame) throws IOException {
            if (frame.hasOriginalIntentChunk()) {
                if (!header.hasOriginalIntentBytes() || received != 0) {
                    throw new IllegalArgumentException("Original intent chunks must precede captured witness");
                }
                var chunk = frame.getOriginalIntentChunk();
                receivedIntent = appendSection(chunk, receivedIntent, header.getOriginalIntentBytes(),
                        intent, stagedIntent);
            } else {
                if (!frame.hasChunk() || receivedIntent != header.getOriginalIntentBytes()) {
                    throw new IllegalArgumentException("Missing complete ordered original intent before witness");
                }
                received = appendSection(frame.getChunk(), received, header.getWitnessBytes(), witness, staged);
            }
        }

        private long appendSection(org.pangrova.protocol.meta.v1.MetaBackupWitnessChunk chunk,
                long offset, long total, MessageDigest digest, OutputStream destination) throws IOException {
            int count = chunk.getData().size();
            if (!chunk.hasOffset() || chunk.getOffset() != offset || count <= 0 || count > DATA_BYTES
                    || count > total - offset || destination == null) {
                throw new IllegalArgumentException("Noncontiguous bounded captured proof chunk");
            }
            for (var buffer : chunk.getData().asReadOnlyByteBufferList()) digest.update(buffer);
            chunk.getData().writeTo(destination);
            return offset + count;
        }

        private void acceptHeader(MetaBackupCapturedReadHeader supplied) throws IOException {
            if (!supplied.hasClaim() || !supplied.hasWitnessBytes() || supplied.getSerializedSize() > CONTROL_BYTES
                    || supplied.getWitnessBytes() < 0 || supplied.getWitnessBytes() > maxCapturedWitnessBytes
                    || (supplied.getClaim().hasCapturedWitness() || supplied.getClaim().hasCoverageCurrentWitness()
                            || supplied.getClaim().hasReceiptIndexPathWitness()
                            || supplied.getClaim().hasReceiptAdmissionWitness())
                            != (supplied.getWitnessBytes() > 0)) {
                throw new IllegalArgumentException("Invalid exact captured witness length");
            }
            digest(supplied.getWitnessSha256());
            var claim = supplied.getClaim();
            boolean admission = claim.hasReceiptAdmissionWitness();
            if (admission) {
                int limit = MetaBackupAuthorityClient.originalIntentLimit(claim.getReceiptAdmissionWitness());
                if (!supplied.hasOriginalIntentBytes() || supplied.getOriginalIntentBytes() <= 0
                        || supplied.getOriginalIntentBytes() > Math.min(maxOriginalIntentBytes, limit)) {
                    throw new IllegalArgumentException("Original intent exceeds exact typed admission bound");
                }
                digest(supplied.getOriginalIntentSha256());
            } else if (supplied.hasOriginalIntentBytes() || !supplied.getOriginalIntentSha256().isEmpty()) {
                throw new IllegalArgumentException("Original intent section not permitted for this proof");
            }
            var revision = validateRead(claim, true);
            if (claim.hasCoverageCurrentWitness()) {
                requireOwner(claim.getCoverageCurrentWitness().getCurrentOwner(), leaf);
            } else if (claim.hasReceiptIndexPathWitness()) {
                requireOwner(claim.getReceiptIndexPathWitness().getCurrentOwner(), leaf);
            }
            var access = captured.select(revision);
            deadline.limit(instant(claim.getAbsoluteDeadline()));
            openSpool(supplied, revision, access);
        }

        private synchronized void openSpool(MetaBackupCapturedReadHeader supplied, ExactObjectRevision revision,
                BackupProviderRoutes.ReadAccess access) throws IOException {
            requireLive();
            original = revision;
            selected = access;
            timeout.cancel(false);
            timeout = cancellation.schedule(this::expire, deadline.remainingNanos(), TimeUnit.NANOSECONDS);
            if (supplied.hasOriginalIntentBytes()) {
                intentFile = Files.createTempFile(staging, "meta-backup-original-intent-", ".spool");
                stagedIntent = Files.newOutputStream(intentFile);
            }
            if (supplied.getWitnessBytes() > 0) {
                file = Files.createTempFile(staging, "meta-backup-witness-", ".spool");
                staged = Files.newOutputStream(file);
            }
            header = supplied;
        }

        @Override public void onCompleted() {
            try {
                final CapturedTransfer ready;
                synchronized (this) {
                    if (stopped || inFlight) return;
                    ready = seal();
                    inFlight = true;
                }
                executor.execute(() -> submit(ready));
            } catch (IOException | RuntimeException failure) {
                synchronized (this) {
                    inFlight = false;
                }
                fail(failure);
            }
        }

        private synchronized CapturedTransfer seal() throws IOException {
            if (header == null || received != header.getWitnessBytes()
                    || receivedIntent != header.getOriginalIntentBytes()
                    || header.hasOriginalIntentBytes() && !MessageDigest.isEqual(
                            intent.digest(), header.getOriginalIntentSha256().toByteArray())
                    || !MessageDigest.isEqual(witness.digest(), header.getWitnessSha256().toByteArray())) {
                throw new IllegalArgumentException("Captured witness length or whole digest mismatch");
            }
            if (staged != null) {
                staged.close();
                staged = null;
            }
            if (stagedIntent != null) {
                stagedIntent.close();
                stagedIntent = null;
            }
            requireLive();
            return new CapturedTransfer(header, original, selected, file, intentFile);
        }

        private void requireAuthority(CapturedTransfer ready) throws IOException {
            gate.requireLive(deadline);
            var proof = ready.header();
            var request = MetaBackupAuthorityRequest.newBuilder().setOriginalPeerCertificateSha256(leaf)
                    .setRead(proof.getClaim()).build();
            try (var input = ready.file() == null ? InputStream.nullInputStream() : Files.newInputStream(ready.file());
                 var originalIntent = ready.intentFile() == null ? InputStream.nullInputStream()
                         : Files.newInputStream(ready.intentFile())) {
                authority.readCaptured(request, proof.getWitnessBytes(), proof.getWitnessSha256(), input,
                        proof.getOriginalIntentBytes(), proof.getOriginalIntentSha256(), originalIntent, deadline);
            }
        }

        private void submit(CapturedTransfer ready) {
            try {
                var claim = ready.header().getClaim();
                transfer(claim, ready.original(), ready.selected(), fixedRetentionOnly(claim, true),
                        this::publish, gate, deadline, () -> requireAuthority(ready));
                synchronized (this) {
                    requireLive();
                    stopped = true;
                    out.onCompleted();
                }
            } catch (IOException | RuntimeException failure) {
                fail(failure);
            } finally {
                release();
            }
        }

        private synchronized void requireLive() {
            if (stopped || out.isCancelled()) throw Status.CANCELLED.asRuntimeException();
            deadline.requireLive();
        }

        private synchronized void publish(MetaBackupReadFrame frame) {
            requireLive();
            out.onNext(frame);
        }

        @Override public void onError(Throwable ignored) { cancel(); }

        private void cancel() {
            synchronized (this) {
                stopped = true;
                if (!inFlight) release();
            }
            gate.cancel();
        }

        private void expire() { fail(Status.DEADLINE_EXCEEDED.asRuntimeException()); }

        private void fail(Throwable failure) {
            try {
                synchronized (this) {
                    boolean publish = !stopped && !out.isCancelled();
                    stopped = true;
                    try {
                        if (publish) out.onError(error(failure));
                    } finally {
                        if (!inFlight) release();
                    }
                }
            } finally {
                gate.cancel();
            }
        }

        private synchronized void release() {
            if (released) return;
            released = true;
            if (timeout != null) timeout.cancel(false);
            try {
                closeCapturedSpool(staged, file);
            } finally {
                try {
                    closeCapturedSpool(stagedIntent, intentFile);
                } finally {
                    operations.release();
                }
            }
        }
    }

    private void closeCapturedSpool(OutputStream output, Path file) {
        try {
            if (output != null) output.close();
        } catch (IOException failure) {
            spoolFailed.set(true);
        } finally {
            try {
                if (file != null) Files.deleteIfExists(file);
            } catch (IOException failure) {
                spoolFailed.set(true);
            }
        }
    }

    private static boolean fixedRetentionOnly(MetaBackupReadClaim request, boolean capturedMethod) {
        if (!capturedMethod) {
            if (request.hasCapturedWitness() || request.hasCapturedCustody() || request.hasCoverageCurrentWitness()
                    || request.hasReceiptIndexPathWitness() || request.hasReceiptAdmissionWitness()) {
                throw new IllegalArgumentException("Captured archive proof requires its exact bounded method");
            }
            return false;
        }
        MetaBackupCapturedReadUse usage;
        switch (request.getCapturedArchiveMemberCase()) {
            case CAPTURED_WITNESS -> {
                var witness = request.getCapturedWitness();
                if (!witness.hasScopeRoute()) {
                    throw new IllegalArgumentException("Missing exact captured archive witness scope");
                }
                usage = witness.getUsage();
            }
            case COVERAGE_CURRENT_WITNESS -> {
                var current = request.getCoverageCurrentWitness();
                if (!current.hasScopeRoute() || !current.hasCurrentOwner()) {
                    throw new IllegalArgumentException("Missing exact current coverage witness scope/owner");
                }
                digest(current.getExpectedProgressSha256());
                usage = current.getUsage();
            }
            case RECEIPT_INDEX_PATH_WITNESS -> {
                var current = request.getReceiptIndexPathWitness();
                if (!current.hasScopeRoute() || !current.hasCurrentOwner()
                        || !current.hasTransferSequence() || current.getTransferSequence() == 0
                        || current.getArchiveOperationId().isEmpty() || current.getArchiveOperationId().size() > 128
                        || !current.hasExpectedApplied()) {
                    throw new IllegalArgumentException("Missing exact receipt index path authority");
                }
                digest(current.getRootCommitmentSha256());
                usage = MetaBackupCapturedReadUse.META_BACKUP_CAPTURED_READ_USE_RANGE;
            }
            case RECEIPT_ADMISSION_WITNESS -> {
                MetaBackupAuthorityClient.originalIntentLimit(request.getReceiptAdmissionWitness());
                usage = MetaBackupCapturedReadUse.META_BACKUP_CAPTURED_READ_USE_RANGE;
            }
            case CAPTURED_CUSTODY -> {
                var custody = request.getCapturedCustody();
                if (!custody.hasScopeRoute() || !custody.hasTransferSequence() || custody.getTransferSequence() == 0
                        || custody.getSlot() != MetaBackupArchiveSlotKind.META_BACKUP_ARCHIVE_SLOT_KIND_RECEIPT
                        && custody.getSlot() != MetaBackupArchiveSlotKind.META_BACKUP_ARCHIVE_SLOT_KIND_INDEX) {
                    throw new IllegalArgumentException("Missing exact captured archive custody");
                }
                usage = custody.getUsage();
            }
            default -> throw new IllegalArgumentException("Missing captured archive membership proof");
        }
        return switch (usage) {
            case META_BACKUP_CAPTURED_READ_USE_RANGE -> false;
            case META_BACKUP_CAPTURED_READ_USE_FIXED_RETENTION -> true;
            default -> throw new IllegalArgumentException("Unknown exact captured archive read purpose");
        };
    }

    private static final class ReadGate {
        private final ServerCallStreamObserver<?> out;
        private boolean cancelled;
        private InputStream body;

        ReadGate(ServerCallStreamObserver<?> out) { this.out = out; }

        private boolean blocked() {
            return !cancelled && !out.isCancelled() && !out.isReady();
        }

        synchronized void signal() {
            if (!blocked()) notifyAll();
        }

        void opened(InputStream original) {
            boolean close;
            synchronized (this) {
                body = original;
                close = cancelled;
            }
            if (close) closeBody(original);
        }

        void cancel() {
            InputStream original;
            synchronized (this) {
                cancelled = true;
                original = body;
                notifyAll();
            }
            if (original != null) closeBody(original);
        }

        synchronized void requireLive(MetaCallDeadline deadline) throws IOException {
            deadline.requireLive();
            if (cancelled || out.isCancelled()) throw new IOException("Backup stream cancelled");
        }

        synchronized void ready(MetaCallDeadline deadline) throws IOException {
            while (blocked()) {
                try {
                    TimeUnit.NANOSECONDS.timedWait(this, deadline.remainingNanos());
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Backup stream interrupted", failure);
                }
            }
            deadline.requireLive();
            if (cancelled || out.isCancelled()) throw new IOException("Backup stream cancelled");
        }

        private static void closeBody(InputStream original) {
            try {
                original.close();
            } catch (IOException failure) {
                throw new java.io.UncheckedIOException(failure);
            }
        }
    }

    @FunctionalInterface
    private interface Operation {
        void run() throws IOException;
    }

    private void run(StreamObserver<?> out, Operation operation) {
        if (!operations.tryAcquire()) {
            out.onError(Status.RESOURCE_EXHAUSTED.asRuntimeException());
            return;
        }
        try {
            executor.execute(() -> {
                try {
                    operation.run();
                    out.onCompleted();
                } catch (IOException | RuntimeException failure) {
                    out.onError(error(failure));
                } finally {
                    operations.release();
                }
            });
        } catch (RuntimeException failure) {
            operations.release();
            out.onError(error(failure));
        }
    }

    private static RuntimeException error(Throwable failure) {
        if (failure instanceof StatusRuntimeException status) return status;
        if (failure instanceof IllegalArgumentException) {
            return Status.INVALID_ARGUMENT.withDescription("Invalid exact backup transfer").asRuntimeException();
        }
        return Status.UNAVAILABLE.withDescription("Backup provider outcome unavailable").asRuntimeException();
    }

    private MetaCallDeadline deadline(AnchorInstant requested) {
        return MetaCallDeadline.start(instant(requested), cap);
    }

    private static boolean ordinary(MetaBackupSlotClaim claim) {
        return claim.getSlotValue() == 3 || claim.getSlotValue() == 4;
    }

    private MetaBackupObjectProvider selectWrite(MetaBackupSlotClaim claim) {
        var requested = target(claim.getTarget());
        if (ordinary(claim)) return captured.selectOrdinaryWrite(requested);
        provider.preflight(requested);
        return provider;
    }

    private static void requireClaim(MetaBackupSlotClaim claim, ByteString leaf) {
        requireClaim(claim);
        requireOwner(claim.getOwner(), leaf);
    }

    private static void requireClaim(MetaBackupSlotClaim claim) {
        if (!claim.hasRoute() || !claim.hasSequence() || claim.getSequence() == 0 || !claim.hasOwner()
                || !claim.hasTarget()
                || !claim.hasAbsoluteDeadline() || !claim.hasRequiredThrough()) {
            throw new IllegalArgumentException("Missing exact original backup claim");
        }
        if (claim.getSlotValue() < 1 || claim.getSlotValue() > 4
                || ordinary(claim) && (claim.getArchiveOperationId().isEmpty()
                        || claim.getArchiveOperationId().size() > 128)
                || !ordinary(claim) && !claim.getArchiveOperationId().isEmpty()) {
            throw new IllegalArgumentException("Wrong exact archive slot/operation identity");
        }
        target(claim.getTarget());
        if (!instant(claim.getRequiredThrough()).isAfter(instant(claim.getAbsoluteDeadline()))) {
            throw new IllegalArgumentException("Original retention must cover the full creation window");
        }
    }

    private static void requireOwner(MetaBackupOwner owner, ByteString leaf) {
        if (!MessageDigest.isEqual(digest(owner.getCertificateSha256()).toByteArray(), leaf.toByteArray())) {
            throw Status.PERMISSION_DENIED.withDescription("Original backup owner identity differs")
                    .asRuntimeException();
        }
    }

    private static ExactObjectRevision.Target target(MetaBackupObjectTarget target) {
        StorageType storage = switch (target.getProvider()) {
            case META_BACKUP_OBJECT_PROVIDER_S3 -> StorageType.S3;
            case META_BACKUP_OBJECT_PROVIDER_OSS -> StorageType.OSS;
            default -> throw new IllegalArgumentException("Unsupported backup object provider");
        };
        digest(target.getContentSha256());
        if (!target.hasSizeBytes()) throw new IllegalArgumentException("Missing exact backup object size");
        return new ExactObjectRevision.Target(storage, hex(target.getProviderScopeSha256()),
                target.getObjectKey(), target.getSizeBytes());
    }

    private static ExactObjectRevision revision(MetaBackupObjectRevision revision) {
        return target(revision.getTarget()).acknowledged(revision.getVersionId());
    }

    private static ByteString digest(ByteString digest) {
        if (digest.size() != 32) throw new IllegalArgumentException("Invalid exact backup digest");
        return digest;
    }

    private static String hex(ByteString value) { return HexFormat.of().formatHex(digest(value).toByteArray()); }

    private static Instant instant(AnchorInstant value) {
        if (!value.hasEpochSecond() || !value.hasNano() || value.getNano() < 0 || value.getNano() >= NANOS_PER_SECOND) {
            throw new IllegalArgumentException("Invalid exact backup instant");
        }
        return Instant.ofEpochSecond(value.getEpochSecond(), value.getNano());
    }

    private static AnchorInstant at(Instant time) {
        return AnchorInstant.newBuilder().setEpochSecond(time.getEpochSecond()).setNano(time.getNano()).build();
    }
}
