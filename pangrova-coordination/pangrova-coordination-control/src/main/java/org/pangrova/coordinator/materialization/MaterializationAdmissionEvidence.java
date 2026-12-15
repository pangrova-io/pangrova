package org.pangrova.coordinator.materialization;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.materialization.AffectedKeyMembership;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.coordinator.metadata.ConnectorWriteBindingFactory;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.api.stage.MaterializationReadScope;
import org.pangrova.execution.api.stage.MaterializationReadScope.SnapshotMember;
import org.pangrova.execution.api.stage.MaterializationReadScope.AppendMember;
import org.pangrova.execution.api.stage.MaterializationReadScope.Member;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.domain.RefreshPlan;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.security.MessageDigest;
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
            PinnedSource target, Optional<BaseRead> base, Optional<MaterializationRetainedReadHolds> roleHolds) {}

    record ProtectedInput(CatalogRegistry registry, QuerySession session, ReadInput compiled,
            SourceProvider provider, PinnedSource target, Optional<BaseRead> base,
            Optional<MaterializationRetainedReadHolds> roleHolds) {
        RetainedInput retained() { return new RetainedInput(registry, session, provider, target, base, roleHolds); }
    }

    record QualifiedReads(Map<String, Member> reads,
            Optional<String> membership, Optional<QualifiedInterval> interval,
            Optional<MaterializationPlanAdmission.BaseEvidence> base) {
        QualifiedReads { reads = Map.copyOf(reads); }
    }

    record QualifiedInterval(MaterializationPlanAdmission.ConnectorIntervalEvidence evidence, ChangeProof proof) {}

    record ReadInput(MaterializationReadScope scope, PlannedQuery insert, SqlCompiler compiler) {}

    record AllocatedOutput(ConnectorOutputTableHandle handle, org.pangrova.protocol.v2.WriteOutputBinding issued,
            WriteAuthorizationReceipt authority) {}

    static MaterializationPlanAdmission capture(RefreshAttempt attempt, RefreshPlan plan, ExecutionAnchor anchor,
            ProtectedInput source, AllocatedOutput output) {
        requireAttempt(attempt, plan, anchor, source.retained());
        var compiled = source.compiled();
        RetainedScanEvidence.requireInsertInput(compiled.scope(), compiled.insert(), compiled.compiler());
        var changes = qualifyReads(attempt, plan, anchor, source.retained());
        var reads = changes.reads();
        var expected = new MaterializationReadScope(compiled.scope().planSha256(),
                java.util.List.copyOf(reads.values()));
        if (!expected.equals(compiled.scope())) {
            throw new IllegalArgumentException("Retained read selection differs from the protected INSERT scope");
        }
        var receipt = output(attempt, source, output,
                changes.membership().isPresent() || changes.interval().isPresent());
        var owner = new MaterializationPlanAdmission.Owner(anchor.executionId(), anchor.ownerId(),
                anchor.ownerIncarnation(), anchor.fencingToken());
        return new MaterializationPlanAdmission(attempt.id(), owner, attempt.sourceVector().canonicalHash(),
                plan.planFingerprint(), changes.membership(), changes.interval().map(QualifiedInterval::evidence),
                compiled.scope(), changes.base(), receipt);
    }

    /** Shared selection before protected compilation and independent requalification before durable admission. */
    static QualifiedReads qualifyReads(RefreshAttempt attempt, RefreshPlan plan, ExecutionAnchor anchor,
            RetainedInput source) {
        requireAttempt(attempt, plan, anchor, source);
        String tenant = attempt.object().tenant().value();
        var selected = source.provider().resolveExactSnapshot(source.target());
        var target = source.target().source();
        var deployment = RetainedCatalogDeployment.open(source.registry(), target.catalog(), tenant);
        String relationKey = PlanningSnapshotSelectors.tableKey(target.catalog(), target.schema(), target.table());
        var targetRead = new SnapshotMember(relationKey, selected.snapshotId().orElseThrow(),
                selected.sourceIdentity(), deployment.fingerprint());
        verifyRoleSelection(source, RetainedReadRole.TARGET, selected, deployment, Optional.of(relationKey));
        deployment.verifyCurrent();
        var reads = new java.util.HashMap<String, Member>();
        reads.put(relationKey, targetRead);
        var changes = qualifyChanges(attempt, plan, source, target, reads);
        return new QualifiedReads(reads, changes.membership(), changes.interval(), changes.base());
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
        if (source.roleHolds().isPresent()) {
            var hold = source.roleHolds().orElseThrow();
            var scope = hold.scope();
            var owner = new MaterializationPlanAdmission.Owner(anchor.executionId(), anchor.ownerId(),
                    anchor.ownerIncarnation(), anchor.fencingToken());
            if (scope.kind() != attempt.refreshKind() || !scope.attempt().equals(attempt.id())
                    || !scope.owner().equals(owner) || scope.controlEpoch() != attempt.fence().controlEpoch()
                    || !scope.base().map(MaterializationRetainedReadHolds.Base::generation)
                            .equals(attempt.baseGeneration())
                    || !scope.base().equals(source.base().map(value -> new MaterializationRetainedReadHolds.Base(
                            value.generation().id(), value.generation().producingAttempt())))) {
                throw new IllegalArgumentException("Admission requires the original durable read member set");
            }
            requireRolePin(source, RetainedReadRole.TARGET, source.target());
        } else {
            requirePin(attempt, source.target(), source.provider());
        }
    }

    private record QualifiedChanges(Optional<String> membership, Optional<QualifiedInterval> interval,
            Optional<MaterializationPlanAdmission.BaseEvidence> base) {}

    private static QualifiedChanges qualifyChanges(RefreshAttempt attempt, RefreshPlan plan, RetainedInput source,
            SourceRef target, Map<String, Member> reads) {
        if (plan.kind() == RefreshKind.FULL) {
            if (source.base().isPresent() || !plan.changeSets().isEmpty()) {
                throw new IllegalArgumentException("FULL admission cannot carry an incremental base");
            }
            return new QualifiedChanges(Optional.empty(), Optional.empty(), Optional.empty());
        }
        var previous = source.base().orElseThrow();
        return switch (plan.kind()) {
            case INCREMENTAL_AFFECTED_KEY -> qualifyAffected(attempt, plan, source, target, previous, reads,
                    ChangeSetMode.AFFECTED_KEY);
            case INCREMENTAL_CDC -> qualifyAffected(attempt, plan, source, target, previous, reads,
                    ChangeSetMode.CDC);
            case INCREMENTAL_PARTITION_REPLACE -> qualifyInterval(attempt, plan, source, target, previous, reads,
                    ChangeSetMode.PARTITION_REPLACE);
            case INCREMENTAL_APPEND_ONLY -> qualifyInterval(attempt, plan, source, target, previous, reads,
                    ChangeSetMode.APPEND_ONLY);
            default -> throw new IllegalArgumentException("Unsupported private retained incremental plan");
        };
    }

    private static QualifiedChanges qualifyAffected(RefreshAttempt attempt, RefreshPlan plan, RetainedInput source,
            SourceRef target, BaseRead previous, Map<String, Member> reads, ChangeSetMode mode) {
        var change = requireChange(attempt, plan, source, target, previous, mode);
        requirePin(attempt, previous.before(), source.provider());
        var keys = change.affectedKeys().orElseThrow();
        String digest = keys.fingerprint(mode, target, source.target().tenant(),
                change.fromSnapshot(), change.toSnapshot());
        var proof = source.provider().verify(previous.before(), source.target(), change);
        if (!proof.complete() || proof.mode() != mode || !Sha256Digests.equalSha256(digest, change.planFingerprint())
                || !Sha256Digests.equalSha256(AffectedKeyMembership.verificationFingerprint(mode, digest),
                        proof.proofFingerprint())) {
            throw new IllegalArgumentException("Grouping membership changed before admission");
        }
        if (keys.keys().isEmpty()) reads.clear();
        return new QualifiedChanges(Optional.of(digest), Optional.empty(),
                Optional.of(appendBase(attempt, source, previous, reads)));
    }

    private static QualifiedChanges qualifyInterval(RefreshAttempt attempt, RefreshPlan plan, RetainedInput source,
            SourceRef target, BaseRead previous, Map<String, Member> reads, ChangeSetMode mode) {
        source.roleHolds().orElseThrow(() -> new IllegalArgumentException(
                "Connector interval admission requires the original durable role owners"));
        var change = requireChange(attempt, plan, source, target, previous, mode);
        requireRolePin(source, RetainedReadRole.BEFORE, previous.before());
        var before = source.provider().resolveExactSnapshot(previous.before());
        var deployment = RetainedCatalogDeployment.open(
                source.registry(), target.catalog(), previous.before().tenant());
        verifyRoleSelection(source, RetainedReadRole.BEFORE, before, deployment, Optional.empty());
        deployment.verifyCurrent();
        var proof = source.provider().verify(previous.before(), source.target(), change);
        if (!proof.complete() || proof.mode() != mode || !proof.source().equals(target)
                || !proof.fromToken().equals(change.fromSnapshot().snapshotToken())
                || !proof.toToken().equals(change.toSnapshot().snapshotToken())) {
            throw new IllegalArgumentException("Interval is not completely proved by the original connector");
        }
        boolean targetRead = mode == ChangeSetMode.APPEND_ONLY || !change.changedPartitions().isEmpty();
        if (!targetRead) {
            reads.clear();
        } else if (mode == ChangeSetMode.APPEND_ONLY) {
            var key = PlanningSnapshotSelectors.tableKey(target.catalog(), target.schema(), target.table());
            var selected = reads.get(key).selected();
            reads.put(key, new AppendMember(selected, before.snapshotId().orElseThrow(), before.sourceIdentity()));
        }
        var interval = new MaterializationPlanAdmission.ConnectorIntervalEvidence(proof.mode(),
                change.planFingerprint(), proof.proofFingerprint(), proof.strategyVersion(), targetRead);
        return new QualifiedChanges(Optional.empty(), Optional.of(new QualifiedInterval(interval, proof)),
                Optional.of(appendBase(attempt, source, previous, reads)));
    }

    private static ChangeSetPlan requireChange(RefreshAttempt attempt, RefreshPlan plan, RetainedInput source,
            SourceRef target, BaseRead previous, ChangeSetMode mode) {
        var change = plan.changeSets().get(target);
        if (plan.changeSets().size() != 1 || change == null || change.mode() != mode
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
            throw new IllegalArgumentException("Incremental plan does not match the exact published base");
        }
        return change;
    }

    private static void requireRolePin(RetainedInput input, RetainedReadRole role, PinnedSource pin) {
        var holds = input.roleHolds().orElseThrow();
        if (!holds.selection(role).expectedPin(holds.scope()).equals(pin)) {
            throw new IllegalArgumentException("Admission requires the original role-owned hold");
        }
    }

    private static void verifyRoleSelection(RetainedInput source, RetainedReadRole role, ConnectorReadSelection actual,
            RetainedCatalogDeployment deployment, Optional<String> relationKey) {
        source.roleHolds().ifPresent(holds -> {
            var original = holds.selection(role);
            var identity = physical(deployment.fingerprint(), actual.schemaIdentity().orElseThrow().tableIdentity());
            if (!original.identity().equals(identity)
                    || original.selectedSnapshot() != actual.snapshotId().orElseThrow()
                    || !original.sourceIdentity().equals(actual.sourceIdentity())
                    || !original.readRelationKey().equals(relationKey)) {
                throw new IllegalArgumentException("Selected source differs from its original retained member");
            }
        });
    }

    private static void requirePin(RefreshAttempt attempt, PinnedSource pin, SourceProvider provider) {
        if (!attempt.object().tenant().value().equals(pin.tenant())
                || !attempt.id().value().toString().equals(pin.pinOwner())
                || !MaterializationSourceReadAdmission.supportsOriginalReadContract(pin.source(), provider)) {
            throw new IllegalArgumentException("Admission requires this attempt's exact qualified retained source");
        }
    }

    /** Reopens the original published version through the connector SPI; the held read must resolve to that base. */
    static MaterializationPlanAdmission.BaseEvidence reopenPublishedBase(NativeMaterializationCommits commits,
            CatalogRegistry registry, QuerySession query, Generation generation) {
        var origin = commits.publishedBase(generation).orElseThrow(() ->
                new IllegalArgumentException("Incremental base lacks its original admitted publication"));
        var table = generation.physicalTable();
        var tenant = generation.object().tenant().value();
        var deployment = RetainedCatalogDeployment.open(registry, table.catalog(), tenant)
                .requireExpected(origin.identity().catalogSha256());
        var session = SessionContextConverter.toConnectorSession(query, table.catalog(), table.schema());
        var connector = registry.metadataForQuery(table.catalog(), session);
        var name = new SchemaTableName(table.schema(), table.table());
        var handle = connector.getPhysicalTableHandle(session, name)
                .withTimeTravelSnapshot(Long.toString(origin.publishedSnapshot()));
        var selected = connector.bindRead(session, handle);
        var live = connector.getTableIdentity(session, selected.handle()).orElseThrow();
        var exact = selected.schemaIdentity().orElseThrow().tableIdentity();
        // Catalog/UUID/location prove it is still the same table. Only the selected snapshot owns its schema.
        if (!live.format().equals(exact.format()) || !live.formatTableUuid().equals(exact.formatTableUuid())
                || !live.location().equals(exact.location()) || selected.snapshotId().orElseThrow()
                        != origin.publishedSnapshot()
                || !origin.identity().equals(physical(deployment.fingerprint(), exact))) {
            throw new IllegalArgumentException("Held physical base differs from its original admitted publication");
        }
        deployment.verifyCurrent();
        return origin;
    }

    private static MaterializationPlanAdmission.BaseEvidence appendBase(RefreshAttempt attempt, RetainedInput source,
            BaseRead base, Map<String, Member> reads) {
        if (source.roleHolds().isPresent()) {
            requireRolePin(source, RetainedReadRole.BASE_PHYSICAL, base.physical());
        } else {
            requirePin(attempt, base.physical(), source.provider());
        }
        var table = base.generation().physicalTable();
        var pinned = base.physical().source();
        if (!table.catalog().equals(pinned.catalog()) || !table.schema().equals(pinned.schema())
                || !table.table().equals(pinned.table())) {
            throw new IllegalArgumentException("Base hold does not identify the exact physical generation");
        }
        var retained = source.provider().resolveExactSnapshot(base.physical());
        var deployment = RetainedCatalogDeployment.open(source.registry(), table.catalog(), base.physical().tenant());
        var session = SessionContextConverter.toConnectorSession(source.session(), table.catalog(), table.schema());
        var metadata = source.registry().metadataForQuery(table.catalog(), session);
        var identity = metadata.getTableIdentity(session, retained.handle()).orElseThrow();
        long snapshot = retained.snapshotId().orElseThrow();
        deployment.verifyCurrent();
        var name = PlanningSnapshotSelectors.tableKey(table.catalog(), table.schema(), table.table());
        verifyRoleSelection(source, RetainedReadRole.BASE_PHYSICAL, retained, deployment, Optional.of(name));
        if (reads.putIfAbsent(name, new SnapshotMember(name, snapshot,
                retained.sourceIdentity(), deployment.fingerprint())) != null) {
            throw new IllegalArgumentException("Base and target read identities collide");
        }
        return new MaterializationPlanAdmission.BaseEvidence(snapshot, physical(deployment.fingerprint(), identity));
    }

    private static MaterializationPlanAdmission.OutputEvidence output(RefreshAttempt attempt, ProtectedInput source,
            AllocatedOutput allocated, boolean incremental) {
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
                || (incremental && authority.permissions().stream()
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
        if (!ConnectorFormat.ICEBERG.formatName().equals(identity.format())) {
            throw new IllegalArgumentException("Unsupported output format identity");
        }
        return new MaterializationPlanAdmission.PhysicalIdentity(catalog, UUID.fromString(identity.formatTableUuid()),
                identity.location(), identity.schemaFingerprint());
    }
}
