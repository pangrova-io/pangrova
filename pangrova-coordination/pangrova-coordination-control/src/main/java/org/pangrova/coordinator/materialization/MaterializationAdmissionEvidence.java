package org.pangrova.coordinator.materialization;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.materialization.AffectedKeyMembership;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.coordinator.metadata.ConnectorWriteBindingFactory;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.domain.RefreshPlan;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/** Private receipt assembly from actual retained SDK reads and the ordinary preissued output contract. */
final class MaterializationAdmissionEvidence {
    private MaterializationAdmissionEvidence() {}

    record BaseRead(Generation generation, PinnedSource physical, PinnedSource before) {
        BaseRead {
            java.util.Objects.requireNonNull(generation, "generation");
            java.util.Objects.requireNonNull(physical, "physical");
            java.util.Objects.requireNonNull(before, "before");
        }
    }

    record RetainedInput(CatalogRegistry registry, QuerySession session, SourceProvider provider,
            PinnedSource target, Optional<BaseRead> base) {}

    record ProtectedInput(CatalogRegistry registry, QuerySession session, SnapshotInput compiled,
            SourceProvider provider, PinnedSource target, Optional<BaseRead> base) {
        RetainedInput retained() { return new RetainedInput(registry, session, provider, target, base); }
    }

    record QualifiedReads(Map<String, QuerySession.RetainedReadSelection> reads,
            Optional<String> membership, Optional<MaterializationPlanAdmission.BaseEvidence> base) {
        QualifiedReads { reads = Map.copyOf(reads); }
    }

    record SnapshotInput(QuerySession.SnapshotReadFence fence, PlannedQuery insert, SqlCompiler compiler) {}

    record AllocatedOutput(ConnectorOutputTableHandle handle, org.pangrova.protocol.v2.WriteOutputBinding issued,
            WriteAuthorizationReceipt authority) {}

    static MaterializationPlanAdmission capture(RefreshAttempt attempt, RefreshPlan plan, ExecutionAnchor anchor,
            ProtectedInput source, AllocatedOutput output) {
        requireAttempt(attempt, plan, anchor, source.retained());
        var compiled = source.compiled();
        RetainedScanEvidence.requireInsertInput(compiled.fence(), compiled.insert(), compiled.compiler());
        var changes = qualifyReads(attempt, plan, anchor, source.retained());
        var reads = changes.reads();
        var expected = QuerySession.SnapshotReadFence.forSources(reads, compiled.fence().planSha256());
        if (!expected.equals(compiled.fence())) {
            throw new IllegalArgumentException("Retained read selection differs from the protected INSERT scope");
        }
        var receipt = output(attempt, source, output, changes.membership().isPresent());
        var canonicalReads = new ArrayList<MaterializationPlanAdmission.SelectedSource>();
        reads.forEach((name, read) -> canonicalReads.add(new MaterializationPlanAdmission.SelectedSource(
                name, read.snapshot(), read.sourceIdentity(), read.catalogSha256())));
        var owner = new MaterializationPlanAdmission.Owner(anchor.executionId(), anchor.ownerId(),
                anchor.ownerIncarnation(), anchor.fencingToken());
        return new MaterializationPlanAdmission(attempt.id(), owner, attempt.sourceVector().canonicalHash(),
                plan.planFingerprint(), changes.membership(), new MaterializationPlanAdmission.ReadEvidence(
                        compiled.fence().planSha256(), canonicalReads), changes.base(), receipt);
    }

    /** Shared selection before protected compilation and independent requalification before durable admission. */
    static QualifiedReads qualifyReads(RefreshAttempt attempt, RefreshPlan plan, ExecutionAnchor anchor,
            RetainedInput source) {
        requireAttempt(attempt, plan, anchor, source);
        String tenant = attempt.object().tenant().value();
        var selected = source.provider().resolveAffectedKeySnapshot(source.target());
        var target = source.target().source();
        var deployment = RetainedCatalogDeployment.open(source.registry(), target.catalog(), tenant);
        var targetRead = new QuerySession.RetainedReadSelection(selected.snapshotId().orElseThrow(),
                selected.sourceIdentity(), deployment.fingerprint());
        deployment.verifyCurrent();
        var reads = new java.util.HashMap<String, QuerySession.RetainedReadSelection>();
        reads.put(PlanningSnapshotSelectors.tableKey(target.catalog(), target.schema(), target.table()), targetRead);
        var changes = qualifyChanges(attempt, plan, source, target, reads);
        return new QualifiedReads(reads, changes.membership(), changes.base());
    }

    private static void requireAttempt(RefreshAttempt attempt, RefreshPlan plan, ExecutionAnchor anchor,
            RetainedInput source) {
        if (!attempt.fence().executionAnchor().equals(anchor.executionId())
                || !anchor.executionId().equals(source.session().queryId())
                || !attempt.object().tenant().value().equals(source.session().tenantId())
                || plan.kind() != attempt.refreshKind() || attempt.sourceVector().snapshots().size() != 1
                || attempt.sourceVector().snapshotOf(source.target().source())
                        .filter(source.target().snapshot()::equals).isEmpty()) {
            throw new IllegalArgumentException("Plan, owner and source do not match the reserved materialization");
        }
        requirePin(attempt, source.target());
    }

    private record QualifiedChanges(Optional<String> membership,
            Optional<MaterializationPlanAdmission.BaseEvidence> base) {}

    private static QualifiedChanges qualifyChanges(RefreshAttempt attempt, RefreshPlan plan, RetainedInput source,
            SourceRef target, Map<String, QuerySession.RetainedReadSelection> reads) {
        if (plan.kind() != RefreshKind.INCREMENTAL_AFFECTED_KEY) {
            if (plan.kind() != RefreshKind.FULL || source.base().isPresent() || !plan.changeSets().isEmpty()) {
                throw new IllegalArgumentException("This private admission supports only full and affected-key plans");
            }
            return new QualifiedChanges(Optional.empty(), Optional.empty());
        }
        var previous = source.base().orElseThrow();
        var change = requireChange(attempt, plan, source, target, previous);
        requirePin(attempt, previous.before());
        var keys = change.affectedKeys().orElseThrow();
        String digest = keys.fingerprint(target, source.target().tenant(), change.fromSnapshot(), change.toSnapshot());
        var proof = source.provider().verifyAffectedKeys(previous.before(), source.target(), change);
        if (!Sha256Digests.equalSha256(digest, change.planFingerprint()) || !proof.complete()
                || !Sha256Digests.equalSha256(AffectedKeyMembership.verificationFingerprint(digest),
                        proof.proofFingerprint())) {
            throw new IllegalArgumentException("Affected-key membership changed before admission");
        }
        if (keys.keys().isEmpty()) reads.clear(); // exact base-only copy; target is still proved above
        return new QualifiedChanges(Optional.of(digest), Optional.of(appendBase(attempt, source, previous, reads)));
    }

    private static org.pangrova.connector.api.materialization.ChangeSetPlan requireChange(RefreshAttempt attempt,
            RefreshPlan plan, RetainedInput source, SourceRef target, BaseRead previous) {
        var change = plan.changeSets().get(target);
        if (plan.changeSets().size() != 1 || change == null || change.affectedKeys().isEmpty()
                || previous.generation().state() != GenerationState.PUBLISHED
                || !previous.generation().object().equals(attempt.object())
                || !previous.generation().incarnation().equals(attempt.incarnation())
                || previous.generation().definitionRevision() != attempt.definitionRevision()
                || previous.generation().sourceVector().snapshots().size() != 1
                || !previous.generation().physicalTable().catalog().equals(target.catalog())
                || attempt.baseGeneration().filter(previous.generation().id()::equals).isEmpty()
                || previous.generation().sourceVector().snapshotOf(target)
                        .filter(change.fromSnapshot()::equals).isEmpty()
                || !change.toSnapshot().equals(source.target().snapshot()) || !previous.before().source().equals(target)
                || !previous.before().snapshot().equals(change.fromSnapshot())) {
            throw new IllegalArgumentException("Affected-key plan does not match the exact published base");
        }
        return change;
    }

    private static void requirePin(RefreshAttempt attempt, PinnedSource pin) {
        if (!attempt.object().tenant().value().equals(pin.tenant())
                || !attempt.id().value().toString().equals(pin.pinOwner())
                || !"iceberg".equals(pin.source().connectorId())) {
            throw new IllegalArgumentException("Admission requires this attempt's exact retained Iceberg source");
        }
    }

    private static MaterializationPlanAdmission.BaseEvidence appendBase(RefreshAttempt attempt, RetainedInput source,
            BaseRead base, Map<String, QuerySession.RetainedReadSelection> reads) {
        requirePin(attempt, base.physical());
        var table = base.generation().physicalTable();
        var pinned = base.physical().source();
        if (!table.catalog().equals(pinned.catalog()) || !table.schema().equals(pinned.schema())
                || !table.table().equals(pinned.table())) {
            throw new IllegalArgumentException("Base hold does not identify the exact physical generation");
        }
        var retained = source.provider().resolveAffectedKeySnapshot(base.physical());
        var deployment = RetainedCatalogDeployment.open(source.registry(), table.catalog(), base.physical().tenant());
        var session = SessionContextConverter.toConnectorSession(source.session(), table.catalog(), table.schema());
        var metadata = source.registry().metadataForQuery(table.catalog(), session);
        var identity = metadata.getTableIdentity(session, retained.handle()).orElseThrow();
        long snapshot = retained.snapshotId().orElseThrow();
        deployment.verifyCurrent();
        var name = PlanningSnapshotSelectors.tableKey(table.catalog(), table.schema(), table.table());
        if (reads.putIfAbsent(name, new QuerySession.RetainedReadSelection(snapshot,
                retained.sourceIdentity(), deployment.fingerprint())) != null) {
            throw new IllegalArgumentException("Base and target read identities collide");
        }
        return new MaterializationPlanAdmission.BaseEvidence(snapshot, physical(deployment.fingerprint(), identity));
    }

    private static MaterializationPlanAdmission.OutputEvidence output(RefreshAttempt attempt, ProtectedInput source,
            AllocatedOutput allocated, boolean affected) {
        var candidate = attempt.candidateTable();
        var target = new QualifiedTableName(candidate.catalog(), candidate.schema(), candidate.table());
        var write = source.compiled().insert().dmlWriteTarget().orElseThrow();
        var handle = allocated.handle();
        var declaration = allocated.authority().declaration();
        if (!declaration.table().equals(target) || declaration.hasGeneratedColumns()
                || !write.declaration().filter(declaration::equals).isPresent()
                || !handle.targetTable().filter(t -> t.schema().equals(candidate.schema())
                        && t.table().equals(candidate.table())).isPresent()
                || !"INSERT".equals(handle.writeMode()) || handle.writeBaseSnapshotId().orElse(0) != -1) {
            throw new IllegalArgumentException("Admission requires an actual empty candidate INSERT allocation");
        }
        var authority = DeferredAuthorizationScopeCodec.decode(allocated.authority().authorizationScope());
        if (!DeferredAuthorizationScopeCodec.encodeWriteReceipt(authority).equals(allocated.authority())
                || (affected && authority.permissions().stream()
                        .anyMatch(p -> p.observedPolicy().rowFilter().isPresent()
                        || p.observedPolicy().columnMasks().values().stream().anyMatch(Optional::isPresent)))) {
            throw new IllegalArgumentException("Admission requires the exact original supported write authority");
        }
        var deployment = RetainedCatalogDeployment.open(source.registry(), candidate.catalog(),
                attempt.object().tenant().value());
        byte[] actual = allocated.issued().toByteArray();
        byte[] canonical = ConnectorWriteBindingFactory.create(deployment.serving(), handle).toByteArray();
        if (!MessageDigest.isEqual(canonical, actual)) {
            throw new IllegalArgumentException("Preissued output differs from the original connector allocation");
        }
        var identity = physical(deployment.fingerprint(), handle.tableIdentity().orElseThrow());
        deployment.verifyCurrent();
        return new MaterializationPlanAdmission.OutputEvidence(identity, Sha256Digests.sha256Hex(actual),
                Sha256Digests.sha256Hex(allocated.authority().authorizationScope()));
    }

    static MaterializationPlanAdmission.PhysicalIdentity physical(String catalog, TableIdentity identity) {
        if (!"ICEBERG".equals(identity.format())) {
            throw new IllegalArgumentException("Unsupported output format identity");
        }
        return new MaterializationPlanAdmission.PhysicalIdentity(catalog, UUID.fromString(identity.formatTableUuid()),
                identity.location(), identity.schemaFingerprint());
    }
}
