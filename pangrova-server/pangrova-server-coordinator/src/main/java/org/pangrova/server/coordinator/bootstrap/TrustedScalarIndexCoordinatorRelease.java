package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.server.bootstrap.enums.ScalarReadKind;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts.ScalarQualificationResolver;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ScalarReadTarget;
import org.pangrova.protocol.catalog.enums.LanceScalarIndexIdentityMode;
import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedDatasetDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.util.Objects;

/** Independent original B-tree producer and observer acceptance bound to registered processes. */
@Internal
public record TrustedScalarIndexCoordinatorRelease(WorkerRole producer, WorkerRole observer) {

    public TrustedScalarIndexCoordinatorRelease {
        requireRole(producer, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD);
        requireRole(observer, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE);
        var produced = producer.proof();
        var observed = observer.proof();
        if (!produced.acceptance().release().equals(observed.acceptance().release())
                || VerifiedDatasetDeployment.scalarPublicationCohort(produced).provider()
                        != VerifiedDatasetDeployment.scalarPublicationCohort(observed).provider()
                || VerifiedDatasetDeployment.scalarPublicationCohort(produced).segments()
                        != VerifiedDatasetDeployment.scalarPublicationCohort(observed).segments()
                || VerifiedDatasetDeployment.scalarPublicationCohort(produced).mode()
                        != VerifiedDatasetDeployment.scalarPublicationCohort(observed).mode()
                || !Sha256Digests.equalSha256(produced.observedArtifacts().coordinatorSha256(),
                        observed.observedArtifacts().coordinatorSha256())
                || producer.worker().workerId().equals(observer.worker().workerId())
                || producer.worker().workerExecutionIdentity().equals(observer.worker().workerExecutionIdentity())) {
            throw new IllegalArgumentException("Scalar index requires two independent Workers of the same release");
        }
    }

    public StorageType provider() {
        return VerifiedDatasetDeployment.scalarPublicationCohort(producer.proof()).provider();
    }

    public int segmentCount() {
        return VerifiedDatasetDeployment.scalarPublicationCohort(producer.proof()).segments();
    }

    /** Protocol identity mode shared by the independently signed producer and observer. */
    public LanceScalarIndexIdentityMode mode() {
        return switch (VerifiedDatasetDeployment.scalarPublicationCohort(producer.proof()).mode()) {
            case RESERVED -> LanceScalarIndexIdentityMode.RESERVED;
            case SDK_ASSIGNED -> LanceScalarIndexIdentityMode.SDK_ASSIGNED;
            case SDK_ASSIGNED_RESIDUAL -> LanceScalarIndexIdentityMode.SDK_ASSIGNED_RESIDUAL;
        };
    }

    /** A signed role cannot be reused with an inventory from another registered process. */
    public record WorkerRole(WorkerInfo worker, VerifiedRole proof) {
        public WorkerRole {
            Objects.requireNonNull(worker);
            Objects.requireNonNull(proof);
            if (worker.healthState() != HealthState.ACTIVE || worker.workerExecutionIdentity() == null
                    || worker.capabilityInventory() == null
                    || !Sha256Digests.equalSha256(proof.observedArtifacts().inventorySha256(),
                            Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()))) {
                throw new IllegalArgumentException("Scalar index role requires its exact registered Worker inventory");
            }
        }

        /** Rechecks the current exact process, endpoints, role inventory and health before dispatch. */
        public boolean matches(WorkerInfo current) {
            return current.healthState() == HealthState.ACTIVE && worker.workerId().equals(current.workerId())
                    && worker.workerExecutionIdentity().equals(current.workerExecutionIdentity())
                    && worker.host().equals(current.host()) && worker.httpPort() == current.httpPort()
                    && worker.transportPort() == current.transportPort()
                    && worker.resultServerPort() == current.resultServerPort()
                    && worker.copyTaskTlsPort() == current.copyTaskTlsPort()
                    && worker.capabilityInventory().equals(current.capabilityInventory());
        }
    }

    static NativeScalarIndexReadProfile readProfile(ScalarReadKind kind) {
        return switch (kind) {
            case SINGLE -> NativeScalarIndexReadProfile.SINGLE;
            case OSS_SINGLE -> NativeScalarIndexReadProfile.OSS_SINGLE;
            case EXACT_TWO -> NativeScalarIndexReadProfile.EXACT_TWO;
            case EXACT_THREE -> NativeScalarIndexReadProfile.EXACT_THREE;
            case EXACT_TWO_RESIDUAL -> NativeScalarIndexReadProfile.EXACT_TWO_RESIDUAL;
        };
    }

    /** Original retained-query authority and a separately signed selected-read process. */
    public record SelectedRead(WorkerRole reader, ScalarQualificationResolver original) {
        public SelectedRead {
            Objects.requireNonNull(reader);
            Objects.requireNonNull(original);
            if (!reader.worker().workerId().equals(
                    VerifiedDatasetDeployment.scalarReadWorkerId(reader.proof()))) {
                throw new IllegalArgumentException("Expected an independent exact B-tree selected-read role");
            }
        }

        /** Confirms the exact assigned registered process and inventory; does not pick a snapshot or grant a pin. */
        public boolean matchesTarget(ScalarReadTarget target, WorkerInfo current) {
            return target.profile() == readProfile(VerifiedDatasetDeployment.scalarReadCohort(reader.proof()).kind())
                    && reader.matches(current) && current.workerId().equals(target.workerId())
                    && current.workerExecutionIdentity().toProto().equals(target.identity())
                    && current.capabilityInventory().equals(target.inventory());
        }
    }

    private static void requireRole(WorkerRole role, TrustedReleaseRole expected) {
        Objects.requireNonNull(role);
        if (role.proof().acceptance().role() != expected
                || !role.worker().workerId().equals(
                        org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarWorkerId(role.proof()))) {
            throw new IllegalArgumentException("Expected an independent exact B-tree publication role");
        }
    }
}
