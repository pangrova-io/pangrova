package org.pangrova.worker.copy;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

/** Worker-side exact publication component. A private selected version is not a governed FILE reference. */
@Internal
public final class StageExactSourcePublisher {
    private final Path stagingRoot;
    private final long maxSourceBytes;
    private final long maxStageNanos;
    private final Set<String> allowedMimeTypes;

    /** Scope must be established by the existing Stage task owner; no independent budget or managed storage client. */
    public StageExactSourcePublisher(Path stagingRoot, long maxSourceBytes, Duration maxStageWallTime,
            Set<String> allowedMimeTypes) {
        this.stagingRoot = Objects.requireNonNull(stagingRoot).toAbsolutePath().normalize();
        this.allowedMimeTypes = Set.copyOf(allowedMimeTypes);
        if (maxSourceBytes <= 0 || maxSourceBytes > StageExactMultipartPublication.MAX_BYTES
                || maxStageWallTime == null || maxStageWallTime.isZero()
                || maxStageWallTime.isNegative() || this.allowedMimeTypes.isEmpty()) {
            throw new IllegalArgumentException("Stage exact source limits must be positive");
        }
        this.maxSourceBytes = maxSourceBytes;
        this.maxStageNanos = maxStageWallTime.toNanos();
    }

    /** The exact Stage root and logical path come from the admitted source; no provider URI interpretation here. */
    public record Source(Supplier<ObjectStoreAccessor> accessor, ObjectLocation location,
                         StageImportManifest.CopyScope scope, StageImportManifest.CopyReceipt prepared,
                         String mimeType) {
        public Source {
            Objects.requireNonNull(accessor);
            Objects.requireNonNull(location);
            Objects.requireNonNull(scope);
            if (!location.profile().name().equals(scope.profileName()) || mimeType == null || mimeType.isBlank()) {
                throw new IllegalArgumentException("Stage exact source differs from its admitted profile or MIME");
            }
        }
    }

    /** The already authorized destination owner and the same original nonce-bound publication ports. */
    public record Destination(Supplier<ObjectStoreAccessor> accessor, ObjectLocation location,
            StageExactPublication.Authority single, StageExactMultipartPublication.Authority multipart) {
        public Destination {
            Objects.requireNonNull(accessor);
            Objects.requireNonNull(location);
            Objects.requireNonNull(single);
            Objects.requireNonNull(multipart);
        }
    }

    /** Reuses the actual Worker source draft, original publication ACK and historical readback. */
    public StageExactPublication.Selection publish(Source source, Destination destination, CopyPreparation budget)
            throws IOException {
        var entry = source.scope().source();
        if (!allowedMimeTypes.contains(source.mimeType())) {
            throw new AccessDeniedException("Stage exact source MIME is not admitted");
        }
        boolean multipart = entry.sizeBytes() > StageExactPublication.MAX_SINGLE_OBJECT_BYTES;
        // Resolve a host-owned provider port exactly once; preflight and actual I/O use that same accessor.
        var accessor = Objects.requireNonNull(destination.accessor().get(), "Stage destination accessor");
        requireDestination(accessor, destination.location(), source.scope(), multipart);
        long deadline = VersionedCopyStager.beginStage(source.scope(), destination.location().revisionScopeSha256(),
                maxSourceBytes, maxStageNanos, budget);
        var revision = source.location().exactRevision(entry.relativePath(),
                entry.immutableVersion(), entry.sizeBytes());
        var admission = admission(deadline, budget);
        // V200/V201 performs the authoritative first prepared-content reservation in its own exact cohort.
        // Never call the legacy Stage prepare or capability signer for a privately selected version.
        var draftSource = new VersionedCopyStager.DraftSource(source.location(), revision, source.scope(),
                source.prepared(), source.mimeType());
        return VersionedCopyStager.withStageDraft(source.accessor(), draftSource, stagingRoot,
                deadline, budget, (receipt, draft) -> multipart
                        ? StageExactMultipartPublication.publish(destination.multipart(), accessor,
                                destination.location(), receipt, draft, admission)
                        : StageExactPublication.publish(destination.single(), accessor,
                                destination.location(), receipt, draft, admission));
    }

    private static void requireDestination(ObjectStoreAccessor accessor, ObjectLocation location,
            StageImportManifest.CopyScope scope, boolean multipart) {
        if (scope.source().sizeBytes() > StageExactMultipartPublication.MAX_BYTES
                || !Sha256Digests.equalSha256(scope.backendSha256(), location.revisionScopeSha256())
                || accessor.storageType() != location.profile().type() || !accessor.supportsExactVersionReads()
                || (multipart ? !accessor.supportsReservedMultipart(location)
                              : !accessor.supportsReservedPut(location))) {
            throw new AccessDeniedException("Stage exact publication destination is not qualified");
        }
    }

    private static StageExactPublication.Admission admission(long deadline, CopyPreparation budget) {
        return new StageExactPublication.Admission() {
            @Override public void checkpoint() {
                VersionedCopyStager.stageCheckpoint(deadline, budget);
            }

            @Override public void reserveWrite(long bytes) {
                checkpoint();
                budget.reserveWrite(bytes);
            }

            @Override public void reserveRead(long bytes) {
                checkpoint();
                budget.reserveRead(bytes);
            }
        };
    }
}
