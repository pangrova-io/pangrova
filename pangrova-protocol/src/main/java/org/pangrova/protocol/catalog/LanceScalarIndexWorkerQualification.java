package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.pangrova.protocol.catalog.enums.LanceScalarIndexIdentityMode;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareRequest;
import org.pangrova.protocol.v2.RuntimeCommandType;

import java.util.Objects;

/** One independently accepted original B-tree role, bound to a Native capability inventory. */
@Internal
public record LanceScalarIndexWorkerQualification(LanceIndexQualificationRole role,
        String acceptanceEvidenceSha256, String nativeInventorySha256, int segments,
        LanceScalarIndexIdentityMode mode, StorageType provider) {
    public LanceScalarIndexWorkerQualification(LanceIndexQualificationRole role,
            String acceptanceEvidenceSha256, String nativeInventorySha256) {
        this(role, acceptanceEvidenceSha256, nativeInventorySha256, 1);
    }

    public LanceScalarIndexWorkerQualification(LanceIndexQualificationRole role,
            String acceptanceEvidenceSha256, String nativeInventorySha256, int segments) {
        this(role, acceptanceEvidenceSha256, nativeInventorySha256, segments,
                LanceScalarIndexIdentityMode.RESERVED, StorageType.S3);
    }

    public LanceScalarIndexWorkerQualification {
        Objects.requireNonNull(role);
        boolean admitted = switch (Objects.requireNonNull(mode)) {
            case RESERVED -> segments == 1 || segments == 2;
            case SDK_ASSIGNED -> segments == 3;
            case SDK_ASSIGNED_RESIDUAL -> segments == 2;
        };
        if ((role != LanceIndexQualificationRole.BUILD && role != LanceIndexQualificationRole.INDEPENDENT_OBSERVE)
                || !admitted
                || (provider != StorageType.S3 && !(provider == StorageType.OSS && segments == 1))
                || !Sha256Digests.isSha256Hex(acceptanceEvidenceSha256)
                || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
            throw new IllegalArgumentException("Expected a signed original scalar publication role");
        }
    }

    /** Checks the current process inventory before the private control can start. */
    public void requireInventory(CapabilityInventory actual) {
        CapabilityInventoryCodec.validate(actual);
        if (!CanonicalProtocolIdentity.current().equals(actual.getProtocol())
                || !Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(actual.toByteArray()))) {
            throw new IllegalStateException("Scalar index acceptance belongs to another registered Native release");
        }
    }

    /** The mode and exact count must match the independently signed release cohort. */
    public void requireOriginalProfile(LanceScalarIndexPrepareRequest original) {
        if (StorageObjectScope.remoteProvider(original.getAcceptedSource().getDatasetUri())
                .filter(provider::equals).isEmpty()) {
            throw new IllegalStateException("Original scalar source differs from this signed Worker provider");
        }
        boolean generated = original.getSdkFragmentsCount() != 0;
        if (generated != (mode != LanceScalarIndexIdentityMode.RESERVED)
                || original.hasSdkResidualFragment() != (mode == LanceScalarIndexIdentityMode.SDK_ASSIGNED_RESIDUAL)) {
            throw new IllegalStateException("Original scalar request differs from this signed Worker identity mode");
        }
        int requested = generated ? LanceSdkScalarIndexRosterWire.requireOriginalScope(original).size()
                : original.getSecondSegmentUuid().isEmpty() ? 1 : 2;
        if (requested != segments) {
            throw new IllegalStateException("Original scalar request differs from this signed Worker cohort");
        }
    }

    /** A producer may not observe its own work; an observer never builds, uploads or retires it. */
    public void requireCommand(RuntimeCommandType command) {
        boolean allowed = switch (command) {
            case RUNTIME_COMMAND_TYPE_PREPARE_LANCE_SCALAR_INDEX, RUNTIME_COMMAND_TYPE_PUT_LANCE_SCALAR_INDEX_MEMBER,
                    RUNTIME_COMMAND_TYPE_RETIRE_LANCE_SCALAR_INDEX -> role == LanceIndexQualificationRole.BUILD;
            case RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_SCALAR_INDEX -> {
                yield role == LanceIndexQualificationRole.INDEPENDENT_OBSERVE;
            }
            default -> false;
        };
        if (!allowed) throw new IllegalStateException("Original scalar command requires its separate Worker role");
    }
}
