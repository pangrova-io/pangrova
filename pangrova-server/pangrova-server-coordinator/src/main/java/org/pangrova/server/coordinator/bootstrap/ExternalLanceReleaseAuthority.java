package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.parser.api.ast.statement.ExternalTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Exact S3 external metadata observation under a separately accepted release and the original DDL owner. */
final class ExternalLanceReleaseAuthority implements ExternalLanceRegistry.ReleaseAuthority {
    record Qualification(String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
            String nativeInventorySha256) {
        Qualification {
            if (!Sha256Digests.isSha256Hex(coordinatorArtifactSha256)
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
    private final Clock clock;
    private final AntlrSqlParser parser = new AntlrSqlParser();

    ExternalLanceReleaseAuthority(String runningArtifact, Qualification proof, Limits limits,
            Dependencies dependencies, Clock clock) {
        this.proof = Objects.requireNonNull(proof);
        this.limits = Objects.requireNonNull(limits);
        this.dependencies = Objects.requireNonNull(dependencies);
        this.clock = Objects.requireNonNull(clock);
        if (!Sha256Digests.equalSha256(runningArtifact, proof.coordinatorArtifactSha256())) {
            throw new IllegalArgumentException("External Lance qualification belongs to another Coordinator artifact");
        }
    }

    @Override public ExternalLanceRegistry.ObservationBudget requireRegistration(CatalogDescriptor catalog,
            ConnectorSession session, SourceTableKey key, String location, long version) {
        var original = original(catalog, session, key);
        if (!(original.statement() instanceof ExternalTableStatement.Register register)
                || !register.location().equals(location) || register.version() != version) {
            throw new IllegalStateException("External observation differs from its original REGISTER statement");
        }
        StorageObjectScope.object("s3", catalog.properties().get("external_read_root"), location);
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
        if (!(original.statement() instanceof ExternalTableStatement.Unregister)) {
            throw new IllegalStateException("External reference retirement requires its original UNREGISTER statement");
        }
        requireCurrent(original);
        return owner(original);
    }

    private ExternalLanceRegistry.OriginalOwner owner(OriginalQuery original) {
        return new ExternalLanceRegistry.OriginalOwner(original.anchor(), () -> requireCurrent(original),
                () -> requireLocal(original));
    }

    private OriginalQuery original(CatalogDescriptor catalog, ConnectorSession session, SourceTableKey key) {
        var authority = session.getQueryAuthority().orElseThrow();
        var state = dependencies.queries().apply(authority.queryId());
        if (state == null || !state.hasConnectorAuthority() || state.connectorAuthority() != authority
                || !state.hasJournalOwnership() || state.journalGrant() == null
                || !authority.queryId().equals(state.journalGrant().executionId())
                || !key.tenant().equals(state.getTenantId()) || !state.isOwnedBy(session.getUser())
                || !"lance".equals(catalog.provider()) || state.getSql() == null) {
            throw new IllegalStateException("External registration requires its exact original DDL admission");
        }
        if (!(parser.parse(state.getSql()) instanceof ExternalTableStatement statement)
                || !statement.tableName().parts().equals(List.of(catalog.name(), key.table().schema(),
                        key.table().table()))) {
            throw new IllegalArgumentException("External registration differs from its original table statement");
        }
        var anchor = state.journalGrant();
        long deadline = Math.min(anchor.expiresAt().toEpochMilli(),
                state.getCreatedAt().plus(limits.queryTimeout()).toEpochMilli());
        var original = new OriginalQuery(catalog, key, state, authority, anchor, statement, deadline);
        requireCurrent(original);
        return original;
    }

    private void requireCurrent(OriginalQuery original) {
        requireLocal(original);
        if (!dependencies.currentExecution().test(original.anchor())) {
            throw new IllegalStateException("Original external registration lost its durable execution owner");
        }
        dependencies.currentCatalog().accept(original.catalog(), original.key().tenant());
    }

    private void requireLocal(OriginalQuery original) {
        var state = original.state();
        var anchor = state.journalGrant();
        var admitted = original.anchor();
        if (dependencies.queries().apply(original.authority().queryId()) != state || state.isTerminal()
                || original.authority().isClosed() || !state.hasJournalOwnership() || anchor == null
                || !anchor.executionId().equals(admitted.executionId())
                || !anchor.ownerId().equals(admitted.ownerId())
                || !anchor.ownerIncarnation().equals(admitted.ownerIncarnation())
                || anchor.fencingToken() != admitted.fencingToken()
                || clock.millis() >= original.deadline() || !anchor.expiresAt().isAfter(clock.instant())) {
            throw new IllegalStateException("Original external registration query is no longer current");
        }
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

    private record OriginalQuery(CatalogDescriptor catalog, SourceTableKey key, QueryStateMachine state,
            ConnectorQueryAuthority authority, ExecutionAnchor anchor, ExternalTableStatement statement,
            long deadline) {}
}
