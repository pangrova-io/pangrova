package org.pangrova.materialization.usecase;

import org.pangrova.materialization.api.enums.RetainedReadRole;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.pangrova.materialization.api.domain.ScheduleClaim;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.domain.PartitionAlignment;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.domain.RefreshPlan;
import org.pangrova.materialization.api.domain.SourcePin;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.refresh.RefreshContext;
import org.pangrova.materialization.api.refresh.StrategyCompatibility;
import org.pangrova.materialization.api.port.ExecutionRequest;
import org.pangrova.materialization.api.port.ExecutionResult;
import org.pangrova.materialization.api.port.SourceSnapshotPinner;
import org.pangrova.persistence.materialization.api.lifecycle.OrdinarySourceHoldEvidenceStore;
import org.pangrova.materialization.api.enums.SourceRetentionMode;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.port.PlannedDefinition;
import org.pangrova.materialization.api.port.PublicationResult;
import org.pangrova.materialization.api.port.PublicationVerification;
import org.pangrova.materialization.api.port.AttemptCommandIntent;
import org.pangrova.materialization.api.port.PublishCommand;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;

/**
 * Runs one reserved refresh attempt through the data plane and publishes it.
 *
 * <p>The executor owns the whole attempt lifecycle after the header and
 * definition are frozen: it pins exact source snapshots, plans and proves any
 * change set, reserves the candidate, executes it, records exact evidence, and
 * publishes under the header CAS. A pre-dispatch failure releases ordinary acquired
 * pins; original retained roles require positive retirement and exact release.
 * An ambiguous execution outcome quarantines the candidate and preserves its holds.</p>
 */
final class MaterializationAttemptExecutor {

    private final KernelPorts ports;
    private final Duration executionLease;
    private final Duration sourcePinTtl;

    MaterializationAttemptExecutor(KernelPorts ports, Duration executionLease,
            Duration sourcePinTtl) {
        this.ports = ports;
        this.executionLease = executionLease;
        this.sourcePinTtl = sourcePinTtl;
    }

    MaterializationOutcome execute(
            MaterializationObject header,
            DefinitionRevision definition,
            PlannedDefinition planned,
            Principal requester,
            Map<String, String> sessionProperties,
            CommandId commandId,
            AttemptCommandIntent intent,
            TriggerKind trigger,
            Optional<ScheduleClaim> scheduleClaim,
            RefreshResolution resolution) {
        Instant now = ports.clock().now();
        MaterializationId object = header.id();
        AttemptId attemptId = new AttemptId(ports.ids().newId());
        GenerationId generationId = new GenerationId(ports.ids().newId());
        PhysicalTableRef candidate = candidateTable(object);
        SourceVector sourceVector = planned.sourceVector();
        RefreshKind kind = resolution.kind();
        Optional<GenerationId> baseGeneration = resolution.base().map(Generation::id);
        ExecutionFence fence = ports.leases().issueExecutionFence(object, executionLease);
        ports.fences().requireValid(fence, now);

        RefreshAttempt attempt = RefreshAttempt.reserve(attemptId, commandId, header, definition, requester,
                new RefreshAttempt.AttemptScope(baseGeneration, kind, sourceVector, trigger,
                        fence, candidate), now);
        Generation generation = Generation.candidate(
                generationId, object, header.incarnation(), definition.revision(), attemptId,
                baseGeneration, candidate, kind, sourceVector, now);
        MaterializationWriteCapability capability =
                ports.authorizer().issueWriteCapability(attempt, generationId);
        SourceRetentionMode retention = selectRetention(attempt);
        Optional<SourceSnapshotPinner.OrdinaryHold> ordinaryHold = Optional.empty();
        Optional<OrdinarySourceHoldEvidenceStore.Target> ordinaryTarget = Optional.empty();
        if (retention == SourceRetentionMode.ATTEMPT_SOURCE_PINS
                && ports.repository().ordinarySourceHoldEvidence().isPresent()
                && kind == RefreshKind.FULL && baseGeneration.isEmpty()) {
            ordinaryHold = ports.sourcePinning().prepareOrdinaryHold(attempt);
            if (ordinaryHold.isPresent()) {
                var hold = ordinaryHold.orElseThrow();
                var expiresAt = now.plus(sourcePinTtl).isBefore(fence.leaseExpiresAt())
                        ? now.plus(sourcePinTtl) : fence.leaseExpiresAt();
                ordinaryTarget = Optional.of(new OrdinarySourceHoldEvidenceStore.Target(attempt,
                        hold.owner(), hold.catalogSha256(), hold.selected(), expiresAt));
            }
        }
        List<SourcePin> pins = retention != SourceRetentionMode.ATTEMPT_SOURCE_PINS
                || ordinaryHold.isPresent() ? List.of()
                : sourceVector.snapshots().entrySet().stream()
                    .map(entry -> SourcePin.acquired(attemptId, entry.getKey(), entry.getValue(),
                            now.plus(sourcePinTtl)))
                    .toList();
        ports.repository().reserveAttempt(attempt, generation, pins, capability, intent,
                scheduleClaim, MaterializationEvents.of(MaterializationEventType.ATTEMPT_RESERVED,
                        object, requester, definition.definer(), commandId, Optional.of(attemptId),
                        Optional.of(generationId), "trigger=" + trigger + ", kind=" + kind, now));

        List<PinnedSource> held = new ArrayList<>();
        Optional<MaterializationRetainedReadHolds> retained = Optional.empty();
        ReaderId baseReader = kind.isIncremental() ? ReaderId.refreshAttempt(attemptId) : null;
        ExecutionRequest request;
        try {
            if (retention != SourceRetentionMode.ATTEMPT_SOURCE_PINS) {
                // V203 owns the role reservation only after the exact attempt is BUILDING.
                // The existing V230 statement/owner fence closes pre-dispatch allocation.
                attempt = markBuilding(attempt);
                MaterializationRetainedReadHolds.Acquired acquired;
                if (retention == SourceRetentionMode.ORIGINAL_INTERVAL_ROLES) {
                    var base = resolution.base().orElseThrow();
                    var reader = new ReaderPin(base.id(), baseReader,
                            "materialization-attempt:" + attempt.id().value(), now.plus(sourcePinTtl), now);
                    acquired = ports.sourcePinning().acquireOriginalInterval(attempt, base, reader);
                } else {
                    acquired = ports.sourcePinning().acquireOriginalFull(attempt);
                }
                var originalHeld = acquired.heldSources();
                acquired.reservation().requireExecutionInput(attempt, originalHeld);
                retained = Optional.of(acquired.reservation());
                held.addAll(originalHeld);
            } else {
                acquireOrdinary(attempt, resolution, held, baseReader, now, ordinaryHold, ordinaryTarget);
            }
            var plan = resolvePlan(definition, resolution, sourceVector, candidate, held,
                    planned.partitionAlignment(), retained);
            if (retention == SourceRetentionMode.ATTEMPT_SOURCE_PINS) {
                attempt = markBuilding(attempt);
            }
            request = new ExecutionRequest(attempt, generation, definition, capability, sessionProperties,
                    Optional.of(plan), held, retained);
        } catch (RuntimeException failure) {
            failBeforeExecution(attempt, generation, failure);
            releaseOrdinaryPins(retention, held, attemptId, baseReader, failure, ordinaryHold.isPresent());
            throw failure;
        }

        ExecutionResult result;
        try {
            result = ports.execution().execute(request);
        } catch (RuntimeException failure) {
            quarantine(attempt, generation, failure);
            // A logical failure or lease expiry cannot establish that issued readers exited.
            // Keep the original physical source holds and base-generation reader for exact recovery.
            throw failure;
        }

        Instant committedAt = ports.clock().now();
        RuntimeException publicationFailure = null;
        try {
            ports.repository().recordCommitEvidence(attemptId, result.evidence(), committedAt);
            RefreshAttempt committed = ports.repository().findAttempt(attemptId)
                    .orElseThrow(() -> MaterializationException.repositoryFailure(
                            "committed attempt disappeared: " + attemptId.value(), null));
            Generation committedGeneration = ports.repository().findGeneration(generationId)
                    .orElseThrow(() -> MaterializationException.repositoryFailure(
                            "committed generation disappeared: " + generationId.value(), null));
            ports.verifiers().verify(
                    new PublicationVerification(committedGeneration, committed, result.evidence()));
            PublicationResult published = ports.repository().publish(
                    new PublishCommand(object, committedGeneration, committed,
                            result.evidence(), fence),
                    MaterializationEvents.of(MaterializationEventType.GENERATION_PUBLISHED, object,
                            requester, definition.definer(), commandId, Optional.of(attemptId),
                            Optional.of(generationId), rowsMessage(result), committedAt));
            return new MaterializationOutcome(
                    published.object(), published.generation(), published.newlyPublished());
        } catch (RuntimeException failure) {
            publicationFailure = failure;
            throw failure;
        } finally {
            releaseOrdinaryPins(retention, held, attemptId, baseReader, publicationFailure,
                    ordinaryHold.isPresent());
        }
    }

    private SourceRetentionMode selectRetention(RefreshAttempt attempt) {
        var retention = Objects.requireNonNull(ports.sourcePinning().selectRetention(attempt), "retention");
        if (retention == SourceRetentionMode.ORIGINAL_FULL_TARGET && (attempt.refreshKind() != RefreshKind.FULL
                || attempt.baseGeneration().isPresent() || attempt.sourceVector().snapshots().size() != 1)) {
            throw MaterializationException.capabilityUnavailable(
                    "Original retained FULL requires one source without a base");
        }
        if (retention == SourceRetentionMode.ORIGINAL_INTERVAL_ROLES && (attempt.baseGeneration().isEmpty()
                || attempt.sourceVector().snapshots().size() != 1
                || (attempt.refreshKind() != RefreshKind.INCREMENTAL_APPEND_ONLY
                        && attempt.refreshKind() != RefreshKind.INCREMENTAL_PARTITION_REPLACE))) {
            throw MaterializationException.capabilityUnavailable(
                    "Original retained interval requires one source, its base and a proven strategy");
        }
        return retention;
    }

    private RefreshAttempt markBuilding(RefreshAttempt attempt) {
        Instant buildingAt = ports.clock().now();
        var building = attempt.markBuilding(buildingAt);
        ports.repository().markAttemptBuilding(attempt.id(), buildingAt);
        return building;
    }

    private void acquireOrdinary(RefreshAttempt attempt, RefreshResolution resolution,
            List<PinnedSource> held, ReaderId baseReader, Instant now,
            Optional<SourceSnapshotPinner.OrdinaryHold> ordinaryHold,
            Optional<OrdinarySourceHoldEvidenceStore.Target> ordinaryTarget) {
        String tenant = attempt.object().tenant().value();
        String owner = attempt.id().value().toString();
        if (ordinaryHold.isPresent()) {
            var hold = ordinaryHold.orElseThrow();
            var evidence = ports.repository().ordinarySourceHoldEvidence().orElseThrow();
            var target = ordinaryTarget.orElseThrow();
            evidence.reserve(target);
            held.add(pinExact(tenant, hold.intended().source(), hold.intended().snapshot(), owner));
            evidence.recordAcquired(target,
                    ports.sourcePinning().acquireOrdinaryObservation(hold.selected()));
            return;
        }
        for (var entry : attempt.sourceVector().snapshots().entrySet()) {
            held.add(pinExact(tenant, entry.getKey(), entry.getValue(), owner));
        }
        if (resolution.base().isPresent()) {
            Generation base = resolution.base().orElseThrow();
            for (var entry : base.sourceVector().snapshots().entrySet()) {
                held.add(pinExact(tenant, entry.getKey(), entry.getValue(), owner));
            }
            if (attempt.refreshKind() == RefreshKind.INCREMENTAL_AFFECTED_KEY
                    || attempt.refreshKind() == RefreshKind.INCREMENTAL_CDC) {
                held.add(ports.sourcePinning().pinPublishedBase(attempt, base));
            }
            ports.repository().pinReader(new ReaderPin(base.id(), baseReader,
                    "materialization-attempt:" + attempt.id().value(), now.plus(sourcePinTtl), now));
        }
    }

    private void releaseOrdinaryPins(SourceRetentionMode retention, List<PinnedSource> held, AttemptId attempt,
            ReaderId baseReader, RuntimeException failure, boolean evidenceBacked) {
        if (retention == SourceRetentionMode.ATTEMPT_SOURCE_PINS && !evidenceBacked) {
            releasePins(held, attempt, baseReader, failure);
        }
        // Original V203 roles and evidence-backed ordinary target holds are not unpinned
        // by the kernel; only positive execution drain and exact release can do that.
    }

    private static String rowsMessage(ExecutionResult result) {
        return result.writtenRows().isPresent()
                ? "rows=" + result.writtenRows().getAsLong() : "rows=unknown";
    }

    /**
     * Builds the executable plan for an attempt that already holds its sources.
     *
     * <p>An incremental attempt pins both endpoints of every source interval,
     * asks the connector to plan and prove the change set, and only then asks
     * the strategy for canonical SQL. Any missing, incomplete, or mismatched
     * proof fails the attempt; it never degrades to a full recomputation.</p>
     */
    private RefreshPlan resolvePlan(DefinitionRevision definition, RefreshResolution resolution,
            SourceVector sourceVector, PhysicalTableRef candidate, List<PinnedSource> held,
            PartitionAlignment alignment, Optional<MaterializationRetainedReadHolds> retained) {
        if (!resolution.kind().isIncremental()) {
            return resolution.strategy().plan(
                    new RefreshContext(definition, Optional.empty(), sourceVector, candidate));
        }
        Generation base = resolution.base().orElseThrow(
                () -> MaterializationException.incrementalUnsupported(
                        "incremental refresh requires a published base generation"));
        ChangeSetMode mode = changeSetMode(resolution.kind());
        Map<SourceRef, ChangeSetPlan> changeSets = new LinkedHashMap<>();
        ChangeProof proof = null;
        for (var entry : sourceVector.snapshots().entrySet()) {
            SourceRef source = entry.getKey();
            SourceSnapshotRef from = base.sourceVector().snapshotOf(source)
                    .orElseThrow(() -> MaterializationException.incrementalUnsupported(
                            "base generation has no snapshot for " + source.canonicalName()));
            if (from.isEmptySource() || entry.getValue().isEmptySource()) {
                throw MaterializationException.incrementalUnsupported(
                        "source " + source.canonicalName()
                                + " was materialized from an empty snapshot and has no change-set interval");
            }
            PinnedSource fromPin = intervalHold(retained, RetainedReadRole.BEFORE, held, source, from);
            PinnedSource toPin = intervalHold(retained, RetainedReadRole.TARGET, held, source, entry.getValue());
            ChangeSetPlan changeSet = planChangeSet(fromPin, toPin, mode, alignment);
            if (proof != null) {
                throw MaterializationException.incrementalUnsupported(
                        "incremental refresh supports exactly one source change set");
            }
            changeSets.put(source, changeSet);
            proof = verifyChangeSet(fromPin, toPin, changeSet);
        }
        if (proof == null) {
            throw MaterializationException.incrementalUnsupported(
                    "incremental refresh resolved no source change set");
        }
        RefreshContext context = new RefreshContext(definition, Optional.of(base), sourceVector,
                candidate, changeSets, Optional.of(proof), alignment, retained.flatMap(value -> value.scope().base()));
        StrategyCompatibility compatibility = resolution.strategy().validate(context);
        if (!compatibility.compatible()) {
            throw MaterializationException.incrementalUnsupported(compatibility.reason());
        }
        RefreshPlan plan = resolution.strategy().plan(context);
        // SQL generation belongs to the strategy, but only the connector supplied and verified
        // the actual held interval, changed partitions, or exact typed key membership.
        if (plan.kind() != resolution.kind() || !context.changeSets().equals(plan.changeSets())) {
            throw MaterializationException.requestRejected(
                    "refresh strategy did not retain the admitted connector change sets");
        }
        resolution.strategy().verify(plan, proof);
        return plan;
    }

    private ChangeSetPlan planChangeSet(PinnedSource from, PinnedSource to, ChangeSetMode mode,
            PartitionAlignment alignment) {
        ChangeSetPlan plan;
        try {
            plan = ports.sourcePinning().changeSet(from, to, mode, alignment);
        } catch (MaterializationSourceException failure) {
            throw MaterializationException.capabilityUnavailable(
                    "cannot plan a " + mode + " change set for " + from.source().canonicalName()
                            + ": " + failure.reason(), failure);
        }
        if (plan == null || !plan.source().equals(from.source())
                || !plan.fromSnapshot().equals(from.snapshot())
                || !plan.toSnapshot().equals(to.snapshot())
                || plan.mode() != mode) {
            throw MaterializationException.requestRejected(
                    "source provider did not return the planned " + mode
                            + " change set for " + from.source().canonicalName());
        }
        return plan;
    }

    private static ChangeSetMode changeSetMode(RefreshKind kind) {
        return switch (kind) {
            case FULL -> throw new IllegalArgumentException("FULL refresh has no change-set mode");
            case INCREMENTAL_APPEND_ONLY -> ChangeSetMode.APPEND_ONLY;
            case INCREMENTAL_PARTITION_REPLACE -> ChangeSetMode.PARTITION_REPLACE;
            case INCREMENTAL_AFFECTED_KEY -> ChangeSetMode.AFFECTED_KEY;
            case INCREMENTAL_CDC -> ChangeSetMode.CDC;
        };
    }

    private ChangeProof verifyChangeSet(PinnedSource from, PinnedSource to, ChangeSetPlan plan) {
        ChangeProof proof;
        try {
            proof = ports.sourcePinning().verify(from, to, plan);
        } catch (MaterializationSourceException failure) {
            throw MaterializationException.capabilityUnavailable(
                    "cannot verify the change set for " + plan.source().canonicalName()
                            + ": " + failure.reason(), failure);
        }
        if (proof == null || !proof.source().equals(plan.source())
                || !proof.fromToken().equals(plan.fromSnapshot().snapshotToken())
                || !proof.toToken().equals(plan.toSnapshot().snapshotToken())
                || proof.mode() != plan.mode()) {
            throw MaterializationException.requestRejected(
                    "source provider did not prove the planned change set for "
                            + plan.source().canonicalName());
        }
        return proof;
    }

    private static PinnedSource intervalHold(Optional<MaterializationRetainedReadHolds> retained,
            RetainedReadRole role, List<PinnedSource> held, SourceRef source, SourceSnapshotRef expected) {
        if (retained.isEmpty()) return hold(held, source, expected);
        var set = retained.orElseThrow();
        var pin = set.selection(role).expectedPin(set.scope());
        if (!pin.source().equals(source) || !pin.snapshot().equals(expected) || !held.contains(pin)) {
            throw MaterializationException.evidenceMismatch("Incremental refresh requires its original role hold");
        }
        return pin;
    }

    private static PinnedSource hold(List<PinnedSource> held, SourceRef source, SourceSnapshotRef expected) {
        return held.stream()
                .filter(pinned -> pinned.source().equals(source)
                        && pinned.snapshot().equals(expected))
                .findFirst()
                .orElseThrow(() -> MaterializationException.requestRejected(
                        "no physical hold exists for " + source.canonicalName() + " at " + expected.snapshotToken()));
    }

    private PinnedSource pinExact(
            String tenant, SourceRef source, SourceSnapshotRef expected, String pinOwner) {
        PinnedSource pinned;
        try {
            pinned = ports.sourcePinning().pin(tenant, source, expected, pinOwner);
        } catch (MaterializationSourceException failure) {
            throw MaterializationException.capabilityUnavailable(
                    "cannot pin source snapshot for " + source.canonicalName()
                            + ": " + failure.reason(), failure);
        }
        if (pinned == null || !tenant.equals(pinned.tenant())
                || !source.equals(pinned.source()) || !expected.equals(pinned.snapshot())
                || !pinOwner.equals(pinned.pinOwner())) {
            MaterializationException mismatch = MaterializationException.requestRejected(
                    "source provider did not pin the exact planned snapshot for "
                            + source.canonicalName());
            if (pinned != null) {
                try {
                    ports.sourcePinning().unpin(pinned);
                } catch (RuntimeException releaseFailure) {
                    mismatch.addSuppressed(releaseFailure);
                }
            }
            throw mismatch;
        }
        return pinned;
    }

    private void releasePins(List<PinnedSource> held, AttemptId attemptId, ReaderId baseReader,
            RuntimeException primary) {
        RuntimeException failure = null;
        if (baseReader != null) {
            try {
                ports.repository().releaseReaderPins(baseReader);
            } catch (RuntimeException releaseFailure) {
                failure = releaseFailure;
            }
        }
        for (PinnedSource pinned : held) {
            try {
                ports.sourcePinning().unpin(pinned);
            } catch (RuntimeException releaseFailure) {
                if (failure == null) {
                    failure = releaseFailure;
                } else {
                    failure.addSuppressed(releaseFailure);
                }
            }
        }
        if (failure == null) {
            try {
                ports.repository().releaseSourcePins(attemptId, ports.clock().now());
            } catch (RuntimeException releaseFailure) {
                failure = releaseFailure;
            }
        }
        if (failure != null) {
            if (primary != null) {
                primary.addSuppressed(failure);
            } else {
                throw MaterializationException.repositoryFailure(
                        "source snapshot pin release failed after the attempt settled", failure);
            }
        }
    }

    private void failBeforeExecution(
            RefreshAttempt attempt, Generation generation, RuntimeException failure) {
        try {
            Instant failedAt = ports.clock().now();
            // markAttemptBuilding may commit before its caller observes an exception. Settle
            // against the recorded state under CAS, never regress a concurrently settled attempt.
            RefreshAttempt recorded = ports.repository().findAttempt(attempt.id())
                    .orElseThrow(() -> MaterializationException.repositoryFailure(
                            "reserved attempt disappeared: " + attempt.id().value(), null));
            if (recorded.state() != AttemptState.PREPARING && recorded.state() != AttemptState.BUILDING) {
                throw MaterializationException.concurrentPublication(
                        "attempt is no longer preparing for dispatch: " + attempt.id().value());
            }
            RefreshAttempt failed = recorded.fail(failure.getClass().getSimpleName(), failedAt);
            ports.repository().settleAttempt(recorded, failed, generation.collect(),
                    MaterializationEvents.of(MaterializationEventType.ATTEMPT_FAILED,
                            attempt.object(), attempt.requesting(), attempt.definer(),
                            Optional.empty(), Optional.of(attempt.id()),
                            Optional.of(generation.id()), "pre-execution preparation failed",
                            failedAt));
        } catch (RuntimeException settlementFailure) {
            failure.addSuppressed(settlementFailure);
        }
    }

    private void quarantine(RefreshAttempt attempt, Generation generation, RuntimeException failure) {
        try {
            Instant quarantinedAt = ports.clock().now();
            String reason = failure.getClass().getSimpleName();
            RefreshAttempt quarantined = attempt.quarantine(reason, quarantinedAt);
            ports.repository().settleAttempt(attempt, quarantined, generation.quarantine(),
                    MaterializationEvents.of(MaterializationEventType.ATTEMPT_QUARANTINED,
                            attempt.object(), attempt.requesting(), attempt.definer(),
                            Optional.empty(), Optional.of(attempt.id()),
                            Optional.of(generation.id()), "ambiguous commit outcome: " + reason,
                            quarantinedAt));
        } catch (RuntimeException settlementFailure) {
            failure.addSuppressed(settlementFailure);
        }
    }

    private PhysicalTableRef candidateTable(MaterializationId object) {
        String hex = ports.ids().newId().toString().replace("-", "");
        String catalog = object.name().parts().get(0);
        return new PhysicalTableRef(catalog, InternalNamespace.SCHEMA_NAME,
                InternalNamespace.candidateTableName(hex));
    }
}
