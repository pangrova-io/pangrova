package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;

import java.time.Clock;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Exact external metadata observation under its separately accepted storage role and original DDL owner. */
final class ExternalLanceReleaseAuthority implements ExternalLanceRegistry.ReleaseAuthority {
    record Qualification(String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
            String nativeInventorySha256, StorageType storage) {
        Qualification {
            if ((storage != StorageType.S3 && storage != StorageType.OSS)
                    || !Sha256Digests.isSha256Hex(coordinatorArtifactSha256)
                    || !Sha256Digests.isSha256Hex(acceptanceEvidenceSha256)
                    || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
                throw new IllegalArgumentException("External Lance registration requires exact independent evidence");
            }
        }
    }

    record Limits(long totalObservationBytes, Duration queryTimeout) {
        Limits {
            Objects.requireNonNull(queryTimeout);
            if (totalObservationBytes < 2 || queryTimeout.isZero() || queryTimeout.isNegative()) {
                throw new IllegalArgumentException("External Lance registration requires explicit positive limits");
            }
        }
    }

    record Dependencies(Function<String, QueryStateMachine> queries, Supplier<WorkerSelector> placement,
            Function<String, WorkerInfo> workers, BiConsumer<CatalogDescriptor, String> currentCatalog,
            Predicate<ExecutionAnchor> currentExecution) {
        Dependencies {
            Objects.requireNonNull(queries);
            Objects.requireNonNull(placement);
            Objects.requireNonNull(workers);
            Objects.requireNonNull(currentCatalog);
            Objects.requireNonNull(currentExecution);
        }
    }

    private final Qualification proof;
    private final Limits limits;
    private final Dependencies dependencies;
    private final ExternalRegistrationQuery originalQueries;

    ExternalLanceReleaseAuthority(String runningArtifact, Qualification proof, Limits limits,
            Dependencies dependencies, Clock clock) {
        this.proof = Objects.requireNonNull(proof);
        this.limits = Objects.requireNonNull(limits);
        this.dependencies = Objects.requireNonNull(dependencies);
        originalQueries = new ExternalRegistrationQuery(
                new ExternalRegistrationQuery.Dependencies(dependencies.queries(), dependencies.currentCatalog(),
                        dependencies.currentExecution()), limits.queryTimeout(), clock);
        if (!Sha256Digests.equalSha256(runningArtifact, proof.coordinatorArtifactSha256())) {
            throw new IllegalArgumentException("External Lance qualification belongs to another Coordinator artifact");
        }
    }

    @Override public ExternalLanceRegistry.ObservationBudget requireRegistration(CatalogDescriptor catalog,
            ConnectorSession session, SourceTableKey key, String location, long version) {
        var original = original(catalog, session, key);
        original.requireRegister(location, version);
        String root = catalog.properties().get("external_read_root");
        if (StorageObjectScope.requireRemoteProvider(root) != proof.storage()) {
            throw new SecurityException("External observation differs from its original release storage role");
        }
        StorageObjectScope.object(proof.storage().name().toLowerCase(Locale.ROOT), root, location);
        var placement = dependencies.placement().get().bindStagePlacement(key.tenant());
        var selected = placement.selectMatching(key.tenant(), candidate -> qualified(candidate)
                && fits(placement, candidate));
        requireCurrentWorker(selected);
        if (!fits(placement, selected)) {
            throw new NoAvailableWorkerException("Original external observation budget no longer fits its Worker");
        }
        var owner = owner(original).withGuard(() -> requireCurrentWorker(selected));
        owner.requireCurrent().run();
        return new ExternalLanceRegistry.ObservationBudget(limits.totalObservationBytes(), original.deadline(),
                selected.workerId(), selected.workerExecutionIdentity(), owner);
    }

    @Override public ExternalLanceRegistry.OriginalOwner requireUnregister(CatalogDescriptor catalog,
            ConnectorSession session, ExternalSourceRegistration registration) {
        var original = original(catalog, session, registration.key());
        original.requireUnregister();
        if (StorageObjectScope.requireRemoteProvider(registration.datasetUri()) != proof.storage()) {
            throw new SecurityException("External retirement differs from its original release storage role");
        }
        original.requireCurrent().run();
        return owner(original);
    }

    private ExternalLanceRegistry.OriginalOwner owner(ExternalRegistrationQuery.Original original) {
        return new ExternalLanceRegistry.OriginalOwner(original.anchor(), original.requireCurrent(),
                original.requireLocal());
    }

    private ExternalRegistrationQuery.Original original(CatalogDescriptor catalog, ConnectorSession session,
            SourceTableKey key) {
        if (!ConnectorFormat.LANCE.connectorId().equals(catalog.provider())) {
            throw new IllegalStateException("External Lance registration requires its original format");
        }
        return originalQueries.open(catalog, session, key);
    }

    private boolean qualified(WorkerInfo candidate) {
        return candidate != null && candidate.healthState() == HealthState.ACTIVE
                && Sha256Digests.matchesSha256(candidate.capabilityInventory().toByteArray(),
                        proof.nativeInventorySha256());
    }

    private boolean fits(WorkerSelector placement, WorkerInfo candidate) {
        try {
            var grant = placement.computeResourceLimit(1, 1, candidate);
            return grant.getNativeMemoryBytes() > 0 && grant.getCpuSlots() > 0
                    && grant.getObjectStoreReadBytes() >= limits.totalObservationBytes();
        } catch (NoAvailableWorkerException departed) {
            return false;
        }
    }

    private void requireCurrentWorker(WorkerInfo original) {
        var current = dependencies.workers().apply(original.workerId());
        if (!qualified(current) || !original.workerExecutionIdentity().equals(current.workerExecutionIdentity())
                || !original.host().equals(current.host()) || original.httpPort() != current.httpPort()
                || !original.admittedInventory().equals(current.admittedInventory())) {
            throw new NoAvailableWorkerException("Original external observation Worker changed before settlement");
        }
    }

}
