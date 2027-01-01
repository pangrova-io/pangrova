package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.ShuffleProofClient;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.AcceptedRecord;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore.OriginalRead;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.protocol.catalog.OriginalResultReadIntent;
import org.pangrova.protocol.meta.v1.RetainedShuffleAttempt;
import org.pangrova.protocol.meta.v1.ShuffleRecoveryEvidence;
import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveLayoutHeader;
import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent;
import org.pangrova.protocol.shuffle.codec.ShuffleEvidencePages;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Query checkpoints, initial SCHEDULED facts and recovered cohorts share one conditional authority. */
abstract class MetaReadCheckpoints implements LiveReadCheckpointJournal, RecoveredTaskDrainJournal {
    @FunctionalInterface
    interface OriginalRecovery {
        Optional<ExecutionAnchor> selectOrClaim(OriginalRead original);
    }

    private volatile OriginalRecovery recovery;
    private java.time.Duration queryTimeout;

    final Optional<java.time.Duration> recoveryTimeout() {
        return recovery == null ? Optional.empty() : Optional.of(queryTimeout);
    }

    private java.util.function.Consumer<ExecutionAnchor> seal;

    final synchronized void bindOriginalRecovery(OriginalRecovery authority,
            java.util.function.Consumer<ExecutionAnchor> seal, java.time.Duration queryTimeout) {
        if (queryTimeout.isNegative() || queryTimeout.isZero()) {
            throw new IllegalArgumentException("Recovered reads require a bounded query timeout");
        }
        if (recovery != null) throw new IllegalStateException("Original read recovery is already installed");
        this.queryTimeout = queryTimeout;
        this.seal = java.util.Objects.requireNonNull(seal);
        recovery = java.util.Objects.requireNonNull(authority);
    }

    /** Called only by the authenticated ordinary replay after checking the retained tenant, key and fingerprint. */
    final boolean adoptOriginal(AcceptedRecord record, QueryAcceptanceRequest request) {
        var authority = recovery;
        if (authority == null || !record.explicitKey() || record.terminal().isPresent()
                || record.assignmentStatementSha256().isPresent()) return false;
        var owner = record.owner();
        var expected = new OriginalRead(owner.queryId(), record.subject().tenant(), owner.coordinatorId(),
                owner.coordinatorIncarnation(), owner.originalFence());
        var selection = authority.selectOrClaim(expected);
        if (selection.isEmpty()) return false;
        var claim = selection.orElseThrow();
        var proof = select(claim);
        if (!expected.queryId().equals(claim.executionId()) || claim.fencingToken() <= expected.token()
                || !proof.event().equals(record.accepted().eventId())
                || !authenticated(proof, expected.tenant(), request)) {
            throw new IllegalStateException("Original read recovery is not bound to the retained acceptance");
        }
        return true;
    }


    // Concurrent Worker exits share one conditional publication per execution.
    private final Object[] exitLocks = java.util.stream.IntStream.range(0, 64)
            .mapToObj(ignored -> new Object()).toArray();

    /** Observe immutable original proposals before reserving a cohort or publishing a new allocation. */
    @FunctionalInterface
    interface ProposalObserver {
        void proposed(ExecutionAnchor grant, UUID event, ShuffleRecoveryEvidence prior, ShuffleRecoveryEvidence next);
    }

    private volatile ProposalObserver observer;

    final synchronized void observeOriginalProposals(ProposalObserver selected) {
        if (observer != null) throw new IllegalStateException("Original proposal observer already installed");
        observer = java.util.Objects.requireNonNull(selected);
    }

    private void observe(ExecutionAnchor grant, ShuffleProofClient client, ShuffleRecoveryEvidence next) {
        var selected = observer;
        if (selected != null && !client.recovering()) selected.proposed(grant, client.event(), client.evidence(), next);
    }

    abstract ShuffleProofClient select(ExecutionAnchor grant);
    abstract Optional<ExecutionAnchor> current(String query);
    abstract void reserve(List<TaskStateEvent> cohort);

    private static ByteString admission(String tenant, QueryAcceptanceRequest retry) {
        var principal = retry.principal().getBytes(StandardCharsets.UTF_8);
        var name = tenant.getBytes(StandardCharsets.UTF_8);
        var digest = ByteBuffer.allocate(name.length + principal.length + 72)
                .putInt(name.length).put(name).putInt(principal.length).put(principal)
                .put(HexFormat.of().parseHex(retry.idempotencyKeyDigest()))
                .put(HexFormat.of().parseHex(retry.requestFingerprint()));
        return ShuffleEvidencePages.digest(ByteString.copyFromUtf8("PANGROVA-META-SHUFFLE-ADMISSION-V1\0")
                .concat(ByteString.copyFrom(digest.array())));
    }

    private static boolean authenticated(ShuffleProofClient client, String tenant, QueryAcceptanceRequest retry) {
        return client.recovering() && !client.empty() && !client.terminal() && retry.explicitKey()
                && client.admission().equals(admission(tenant, retry));
    }

    @Override
    public boolean freezeLiveReadCheckpoint(ExecutionAnchor owner, UUID event, byte[] checkpoint) {
        if (checkpoint.length == 0 || checkpoint.length > MAX_CHECKPOINT_BYTES) {
            throw new IllegalArgumentException("Invalid original checkpoint");
        }
        var client = select(owner);
        if (client.recovering() || !client.event().equals(event)) return false;
        var frozen = ByteString.copyFrom(checkpoint);
        if (!client.empty()) return client.evidence().getCheckpoint().equals(frozen);
        client.publish(ShuffleRecoveryEvidence.newBuilder().setCheckpoint(frozen).build());
        return true;
    }

    @Override
    public boolean recordOriginalShuffle(ExecutionAnchor owner, UUID event, int stage, long epoch,
            byte[] registration, byte[] publication) {
        var client = select(owner);
        if (client.recovering() || client.empty() || !client.event().equals(event)) return false;
        var current = client.evidence();
        var update = current.toBuilder();
        if (!record(update, stage, epoch, registration, publication)) return false;
        var next = update.build();
        if (!current.equals(next)) {
            if (next.getAllocationsCount() > current.getAllocationsCount()) observe(owner, client, next);
            client.publish(next);
        }
        return true;
    }

    private static boolean record(ShuffleRecoveryEvidence.Builder update, int stage, long epoch,
            byte[] registration, byte[] publication) {
        var slot = new ShuffleAttempt(stage, epoch);
        var fact = new ShuffleEvidence(registration, publication);
        var row = RetainedShuffleAttempt.newBuilder().setStage(slot.stage()).setEpoch(slot.epoch())
                .setRegistration(ByteString.copyFrom(fact.registration()));
        if (publication != null) row.setPublication(ByteString.copyFrom(fact.publication()));
        for (int i = 0; i < update.getAllocationsCount(); i++) {
            var saved = update.getAllocations(i);
            if (saved.getStage() != stage || saved.getEpoch() != epoch) continue;
            if (!row.getRegistration().equals(saved.getRegistration())) return false;
            if (publication == null) return true;
            if (!saved.getPublication().isEmpty()) return saved.getPublication().equals(row.getPublication());
            update.setAllocations(i, row);
            return true;
        }
        if (publication != null) return false;
        update.addAllocations(row);
        return true;
    }

    final boolean appendOriginalCohort(ExecutionAnchor grant, List<TaskStateEvent> cohort) {
        var client = select(grant);
        if (client.recovering()) return false;
        return issue(client, grant, client.evidence().toBuilder(), cohort);
    }

    private boolean issue(ShuffleProofClient client, ExecutionAnchor grant, ShuffleRecoveryEvidence.Builder update,
            List<TaskStateEvent> cohort) {
        var tasks = QueryStateJournal.requireTaskIssuanceCohort(cohort);
        if (tasks.size() + update.getTasksCount() > MAX_ORIGINAL_ISSUANCES) return false;
        var ids = new HashSet<String>();
        var events = new HashSet<ByteString>();
        for (var row : update.getTasksList()) {
            ids.add(MetaShuffleIssuances.decode(row).taskId());
            events.add(row.getEventId());
        }
        for (var task : tasks) {
            var row = MetaShuffleIssuances.encode(task, grant);
            if (!ids.add(task.taskId()) || !events.add(row.getEventId())) return false;
            update.addTasks(row);
        }
        // Partial reservations never permit sends. The caller must receive
        // the one proof receipt before sending the first member of the cohort.
        var next = update.build();
        observe(grant, client, next);
        reserve(tasks);
        client.publish(next);
        return true;
    }

    private static Checkpoint checkpoint(ShuffleProofClient client, ShuffleRecoveryEvidence current) {
        var facts = new HashMap<ShuffleAttempt, ShuffleEvidence>();
        for (var row : current.getAllocationsList()) {
            var id = new ShuffleAttempt(row.getStage(), row.getEpoch());
            var fact = new ShuffleEvidence(row.getRegistration().toByteArray(),
                    row.getPublication().isEmpty() ? null : row.getPublication().toByteArray());
            if (facts.putIfAbsent(id, fact) != null) throw new IllegalStateException("Duplicate Shuffle attempt");
        }
        var tasks = current.getTasksList().stream().map(MetaShuffleIssuances::decode).toList();
        // The successor anchor is installed only after the original TaskWindow
        // and Coordinator work have proven drain. Current tasks need their own exits.
        var drain = tasks.isEmpty() ? RecoveredTaskDrainOutcome.MISSING_ISSUANCE
                : RecoveredTaskDrainOutcome.CONFIRMED;
        return new Checkpoint(client.event(), current.getCheckpoint().toByteArray(), facts, tasks, drain);
    }

    private static boolean before(Checkpoint state, ExecutionAnchor claim) {
        return state.originalIssuances().stream().allMatch(task -> task.queryId().equals(claim.executionId())
                && task.issuance().fencingToken() < claim.fencingToken());
    }

    @Override
    public Optional<Checkpoint> observeLiveReadCheckpoint(ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry) {
        var client = select(claim);
        if (!authenticated(client, tenant, retry)) return Optional.empty();
        return Optional.of(checkpoint(client, client.evidence())).filter(state -> before(state, claim));
    }

    @Override
    public Optional<Checkpoint> observeOriginalResultFrontier(ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry) {
        var client = select(claim);
        if (!authenticated(client, tenant, retry)) return Optional.empty();
        var current = client.evidence();
        var state = checkpoint(client, current);
        return resultReady(claim, retry, current, state) ? Optional.of(state) : Optional.empty();
    }

    private static boolean resultReady(ExecutionAnchor claim, QueryAcceptanceRequest retry,
            ShuffleRecoveryEvidence current, Checkpoint state) {
        if (state.observedDrain() != RecoveredTaskDrainOutcome.CONFIRMED) return false;
        if (current.getAdaptiveLayout().isEmpty()) return before(state, claim);
        if (current.getAdaptiveIntent().isEmpty()) return false;
        try {
            var layout = OriginalAdaptiveLayoutHeader.inspect(current.getAdaptiveLayout().toByteArray());
            var intent = OriginalAdaptiveShuffleIntent.decode(current.getAdaptiveIntent().toByteArray());
            var issuing = adaptiveIssuingEvidence(claim, intent);
            if (issuing == null || !layout.admission().equals(state.eventId())
                    || !layout.requestSha256().equals(retry.requestFingerprint())
                    || !OriginalResultEvidence.matchesResultTopology(state, layout.terminalStage(), 1)) return false;
            var slot = state.shuffle().get(new ShuffleAttempt(layout.computeStage(), intent.generation()));
            if (slot == null || slot.publication() == null
                    || !OriginalAdaptiveEvidence.validPublication(slot.publication())) return false;
            if (state.originalIssuances().stream().anyMatch(task -> task.stageId() == layout.terminalStage()
                    || task.stageId() != layout.computeStage()
                            && task.issuance().fencingToken() >= claim.fencingToken())) return false;
            var tasks = stage(state, layout.computeStage());
            return OriginalAdaptiveEvidence.matchesIssuance(issuing, layout, intent.generation(),
                    slot.registration(), tasks) && OriginalAdaptiveEvidence.matchesReservedGrant(
                    issuing, layout, intent.generation(), slot.registration(), intent, tasks)
                    && MetaShuffleIssuances.allExited(current, layout.computeStage(), true);
        } catch (IOException invalid) {
            throw new IllegalStateException("Invalid original adaptive result proof", invalid);
        }
    }

    private static List<TaskStateEvent> stage(Checkpoint state, int stage) {
        return state.originalIssuances().stream().filter(task -> task.stageId() == stage).toList();
    }

    /** Historical identity used only for verifying already signed and journaled attempts, never for writes. */
    static ExecutionAnchor adaptiveIssuingEvidence(ExecutionAnchor claim, OriginalAdaptiveShuffleIntent intent) {
        if (!claim.executionId().equals(intent.queryId()) || intent.fence() > claim.fencingToken()) return null;
        if (intent.fence() == claim.fencingToken()) {
            return claim.ownerId().equals(intent.ownerId()) && claim.ownerIncarnation().equals(intent.incarnation())
                    ? claim : null;
        }
        long issuedDeadline = intent.partitions().stream()
                .mapToLong(OriginalAdaptiveShuffleIntent.PartitionIntent::deadlineEpochMs).max().orElseThrow();
        return new ExecutionAnchor(intent.queryId(), intent.ownerId(), intent.incarnation(), intent.fence(),
                java.time.Instant.EPOCH, java.time.Instant.ofEpochMilli(issuedDeadline));
    }


    @Override
    public boolean mayAwaitOriginalReadRetry(ExecutionAnchor claim) {
        return worthWaiting(claim, false);
    }

    @Override
    public boolean mayAwaitOriginalAdaptiveRetry(ExecutionAnchor claim) {
        return worthWaiting(claim, true);
    }

    private boolean worthWaiting(ExecutionAnchor claim, boolean adaptive) {
        var client = select(claim);
        if (!client.recovering() || client.empty() || client.terminal()) return false;
        var current = client.evidence();
        var observed = checkpoint(client, current);
        if (!before(observed, claim)) return false;
        try {
            if (adaptive) {
                return OriginalResultEvidence.mayAwaitInitialAdaptiveRetry(observed);
            }
            var graph = org.pangrova.common.json.CanonicalJsonMapper.readValue(
                    observed.bytes(), com.fasterxml.jackson.databind.JsonNode.class);
            int result = graph.path("resultStage").asInt(-1);
            int count = graph.path("resultPartitions").asInt(-1);
            return result >= 0 && count > 0 && count <= 16 && stage(observed, result).isEmpty()
                    && OriginalResultEvidence.matchesResultTopology(observed, result, count);
        } catch (IOException invalid) {
            throw new IllegalStateException("Corrupt original read graph", invalid);
        }
    }

    private static boolean validResult(ExecutionAnchor claim, Checkpoint observed, OriginalResultReadIntent intent)
            throws IOException {
        return intent.queryId().equals(claim.executionId()) && intent.coordinatorId().equals(claim.ownerId())
                && intent.incarnation().equals(claim.ownerIncarnation()) && intent.fence() == claim.fencingToken()
                && intent.partitions().stream().allMatch(p -> p.deadlineEpochMs() <= claim.expiresAt().toEpochMilli())
                && stage(observed, intent.stageId()).isEmpty()
                && OriginalResultEvidence.matchesResultTopology(observed, intent.stageId(), intent.partitions().size())
                && OriginalResultEvidence.matchesOriginalAllocations(observed, intent);
    }

    @Override
    public boolean prepareRecoveredReadIntent(ExecutionAnchor claim, String tenant, QueryAcceptanceRequest retry,
            Checkpoint witnessed, byte[] canonical) {
        var client = select(claim);
        if (!authenticated(client, tenant, retry)) return false;
        var current = client.evidence();
        var observed = checkpoint(client, current);
        try {
            var intent = OriginalResultReadIntent.decode(canonical);
            if (!witnessed.sameConfirmedEvidence(observed) || !resultReady(claim, retry, current, observed)
                    || !validResult(claim, observed, intent)) return false;
            client.limit(java.time.Instant.ofEpochMilli(intent.partitions().stream()
                    .mapToLong(OriginalResultReadIntent.PartitionIntent::deadlineEpochMs).min().orElseThrow()));
            var encoded = ByteString.copyFrom(canonical);
            if (!current.getResultIntent().isEmpty()) {
                if (current.getResultIntent().equals(encoded)) return true;
                var previous = OriginalResultReadIntent.decode(current.getResultIntent().toByteArray());
                if (current.getAdaptiveLayout().isEmpty() || previous.fence() >= claim.fencingToken()
                        || !previous.queryId().equals(claim.executionId())
                        || previous.stageId() != intent.stageId()) return false;
            }
            client.publish(current.toBuilder().setResultIntent(encoded).build());
            return true;
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Invalid original result intent", malformed);
        }
    }

    @Override
    public boolean issueRecoveredResult(ExecutionAnchor claim, String tenant, QueryAcceptanceRequest retry,
            Checkpoint witnessed, int resultStage, List<TaskStateEvent> cohort) {
        var client = select(claim);
        if (!authenticated(client, tenant, retry)) return false;
        var current = client.evidence();
        var observed = checkpoint(client, current);
        if (current.getResultIntent().isEmpty()) return false;
        try {
            var intent = OriginalResultReadIntent.decode(current.getResultIntent().toByteArray());
            if (!witnessed.sameConfirmedEvidence(observed) || !resultReady(claim, retry, current, observed)
                    || resultStage != intent.stageId() || !validResult(claim, observed, intent)
                    || !OriginalResultEvidence.exactReservedSeals(intent, cohort)) return false;
            client.limit(java.time.Instant.ofEpochMilli(intent.partitions().stream()
                    .mapToLong(OriginalResultReadIntent.PartitionIntent::deadlineEpochMs).min().orElseThrow()));
            return issue(client, claim, current.toBuilder(), cohort);
        } catch (IOException malformed) {
            throw new IllegalStateException("Invalid durable result intent", malformed);
        }
    }

    @Override
    public boolean reserveOriginalAdaptiveLayout(ExecutionAnchor claim, String tenant, QueryAcceptanceRequest retry,
            Checkpoint witnessed, byte[] encoded) {
        var client = select(claim);
        if (!authenticated(client, tenant, retry)) return false;
        var current = client.evidence();
        var observed = checkpoint(client, current);
        if (!witnessed.sameConfirmedEvidence(observed) || !current.getResultIntent().isEmpty()
                || !before(observed, claim)) return false;
        try {
            var layout = OriginalAdaptiveLayoutHeader.inspect(encoded);
            if (!OriginalAdaptiveEvidence.matches(observed, claim.executionId(), retry.requestFingerprint(), layout)) {
                return false;
            }
            var value = ByteString.copyFrom(encoded);
            if (!current.getAdaptiveLayout().isEmpty()) return current.getAdaptiveLayout().equals(value);
            client.publish(current.toBuilder().setAdaptiveLayout(value).build());
            return true;
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Invalid adaptive layout", malformed);
        }
    }

    @Override
    public Optional<byte[]> reopenOriginalAdaptiveLayout(ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry) {
        var client = select(claim);
        if (!authenticated(client, tenant, retry)) return Optional.empty();
        var current = client.evidence();
        if (current.getAdaptiveLayout().isEmpty() || !current.getResultIntent().isEmpty()) return Optional.empty();
        var observed = checkpoint(client, current);
        try {
            var encoded = current.getAdaptiveLayout().toByteArray();
            var layout = OriginalAdaptiveLayoutHeader.inspect(encoded);
            return before(observed, claim) && OriginalAdaptiveEvidence.matches(observed, claim.executionId(),
                    retry.requestFingerprint(), layout) ? Optional.of(encoded) : Optional.empty();
        } catch (IOException malformed) {
            throw new IllegalStateException("Invalid retained adaptive layout", malformed);
        }
    }

    private static boolean adaptiveAttempt(ShuffleRecoveryEvidence current, ByteString layout,
            Checkpoint state, Checkpoint witnessed, ExecutionAnchor owner, QueryAcceptanceRequest retry)
            throws IOException {
        return !layout.isEmpty() && layout.equals(current.getAdaptiveLayout()) && current.getResultIntent().isEmpty()
                && before(state, owner) && witnessed.sameConfirmedEvidence(state)
                && OriginalAdaptiveEvidence.matches(state, owner.executionId(), retry.requestFingerprint(),
                        OriginalAdaptiveLayoutHeader.inspect(layout.toByteArray()));
    }

    private static void limit(ShuffleProofClient client, OriginalAdaptiveShuffleIntent intent) {
        client.limit(java.time.Instant.ofEpochMilli(intent.partitions().stream()
                .mapToLong(OriginalAdaptiveShuffleIntent.PartitionIntent::deadlineEpochMs).min().orElseThrow()));
    }

    @Override
    public boolean reserveOriginalAdaptiveShuffleIntent(ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry, Checkpoint witnessed, byte[] saved, byte[] registration, byte[] canonical) {
        var client = select(claim);
        if (!authenticated(client, tenant, retry)) return false;
        var current = client.evidence();
        var state = checkpoint(client, current);
        try {
            var layout = OriginalAdaptiveLayoutHeader.inspect(saved);
            var intent = OriginalAdaptiveShuffleIntent.decode(canonical);
            if (!adaptiveAttempt(current, ByteString.copyFrom(saved), state, witnessed, claim, retry)
                    || !OriginalAdaptiveEvidence.matchesGrantIntent(claim, layout, registration, intent)) return false;
            limit(client, intent);
            var encoded = ByteString.copyFrom(canonical);
            var registered = ByteString.copyFrom(registration);
            if (!current.getAdaptiveIntent().isEmpty()) {
                if (current.getAdaptiveIntent().equals(encoded)) {
                    return current.getAdaptiveRegistration().equals(registered);
                }
                var previous = OriginalAdaptiveShuffleIntent.decode(current.getAdaptiveIntent().toByteArray());
                if (!previous.queryId().equals(claim.executionId()) || previous.fence() >= claim.fencingToken()
                        || previous.stageId() != intent.stageId() || previous.generation() != intent.generation()
                        || !previous.outputAllocation().equals(intent.outputAllocation())) return false;
            }
            client.publish(current.toBuilder().setAdaptiveIntent(encoded).setAdaptiveRegistration(registered).build());
            return true;
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Invalid adaptive Shuffle reservation", malformed);
        }
    }

    @Override
    public boolean issueOriginalAdaptiveCompute(ExecutionAnchor claim, String tenant, QueryAcceptanceRequest retry,
            Checkpoint witnessed, byte[] saved, long generation, byte[] registration, List<TaskStateEvent> cohort) {
        var client = select(claim);
        if (!authenticated(client, tenant, retry)) return false;
        var current = client.evidence();
        var state = checkpoint(client, current);
        if (current.getAdaptiveIntent().isEmpty()
                || !current.getAdaptiveRegistration().equals(ByteString.copyFrom(registration))) return false;
        try {
            var layout = OriginalAdaptiveLayoutHeader.inspect(saved);
            var intent = OriginalAdaptiveShuffleIntent.decode(current.getAdaptiveIntent().toByteArray());
            if (!adaptiveAttempt(current, ByteString.copyFrom(saved), state, witnessed, claim, retry)
                    || !OriginalAdaptiveEvidence.matchesIssuance(claim, layout, generation, registration, cohort)
                    || !OriginalAdaptiveEvidence.matchesReservedGrant(claim, layout, generation, registration,
                            intent, cohort)) return false;
            limit(client, intent);
            var update = current.toBuilder();
            return record(update, layout.computeStage(), generation, registration, null)
                    && issue(client, claim, update, cohort);
        } catch (IOException invalid) {
            throw new IllegalStateException("Corrupt original adaptive issuance", invalid);
        }
    }

    @Override
    public boolean publishOriginalAdaptiveCompute(ExecutionAnchor claim, String tenant, QueryAcceptanceRequest retry,
            byte[] saved, long generation, byte[] registration, byte[] verifiedPublication) {
        var client = select(claim);
        if (!authenticated(client, tenant, retry)) return false;
        var current = client.evidence();
        if (current.getAdaptiveIntent().isEmpty() || !current.getResultIntent().isEmpty()
                || !current.getAdaptiveLayout().equals(ByteString.copyFrom(saved))
                || !current.getAdaptiveRegistration().equals(ByteString.copyFrom(registration))) return false;
        try {
            var layout = OriginalAdaptiveLayoutHeader.inspect(saved);
            var intent = OriginalAdaptiveShuffleIntent.decode(current.getAdaptiveIntent().toByteArray());
            var tasks = stage(checkpoint(client, current), layout.computeStage());
            if (!client.event().equals(layout.admission()) || !layout.requestSha256().equals(retry.requestFingerprint())
                    || !OriginalAdaptiveEvidence.matchesIssuance(claim, layout, generation, registration, tasks)
                    || !OriginalAdaptiveEvidence.matchesReservedGrant(claim, layout, generation, registration,
                            intent, tasks)
                    || !OriginalAdaptiveEvidence.validPublication(verifiedPublication)
                    || !MetaShuffleIssuances.allExited(current, layout.computeStage(), true)) return false;
            var update = current.toBuilder();
            if (!record(update, layout.computeStage(), generation, registration, verifiedPublication)) return false;
            if (!current.equals(update.build())) client.publish(update.build());
            return true;
        } catch (IOException invalid) {
            throw new IllegalArgumentException("Invalid original adaptive publication", invalid);
        }
    }

    @Override
    public boolean retainJoinedResultExit(String executionId, String taskId, String incarnation, long fence,
            String attemptSha256, byte[] compactReceipt) {
        if (compactReceipt.length == 0 || compactReceipt.length >
                org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal.MAX_RECEIPT_BYTES) {
            throw new IllegalArgumentException("Invalid recovered Shuffle exit length");
        }
        var receipt = ByteString.copyFrom(compactReceipt);
        synchronized (exitLocks[Math.floorMod(executionId.hashCode(), exitLocks.length)]) {
            return retainExit(executionId, taskId, incarnation, fence, attemptSha256, receipt);
        }
    }

    private boolean retainExit(String executionId, String taskId, String incarnation, long fence,
            String attemptSha256, ByteString receipt) {
        var current = current(executionId);
        if (current.isEmpty()) return false;
        var claim = current.orElseThrow();
        if (!claim.ownerIncarnation().equals(incarnation) || claim.fencingToken() != fence) return false;
        var client = select(claim);
        if (client.empty() || !client.recovering() || client.terminal()) return false;
        var original = client.evidence();
        for (int i = 0; i < original.getTasksCount(); i++) {
            var row = original.getTasks(i);
            var event = MetaShuffleIssuances.decode(row);
            if (!taskId.equals(event.taskId())) continue;
            if (!event.queryId().equals(executionId) || !claim.ownerId().equals(event.context().coordinatorId())
                    || !event.issuance().ownerIncarnation().equals(incarnation)
                    || event.issuance().fencingToken() != fence
                    || !event.issuance().drainIdentity().attemptSha256().equals(attemptSha256)
                    || !MetaShuffleIssuances.matchesPhase(original, row)
                    || !MetaShuffleIssuances.validExit(row, receipt, false)) return false;
            if (!row.getExitReceipt().isEmpty()) return receipt.equals(row.getExitReceipt());
            client.publish(original.toBuilder().setTasks(i, row.toBuilder().setExitReceipt(receipt)).build());
            return true;
        }
        return false;
    }

    @Override
    public java.util.Set<String> observedRecoveryExecutions(java.util.Set<String> claims) {
        var present = new HashSet<String>();
        for (String id : claims) {
            var owner = current(id);
            if (owner.isEmpty()) continue;
            var proof = select(owner.orElseThrow());
            if (proof.recovering() && !proof.empty()) present.add(id);
        }
        return java.util.Set.copyOf(present);
    }

    @Override
    public List<IssuedAttempt> pendingTaskDrains(ExecutionAnchor claim, long afterRowId) {
        if (afterRowId < 0 || afterRowId > MAX_ORIGINAL_ISSUANCES) {
            throw new IllegalArgumentException("Invalid original read drain cursor");
        }
        var client = select(claim);
        if (!client.recovering() || client.terminal() || client.empty()) return List.of();
        return pending(client.evidence(), claim, (int) afterRowId);
    }

    // Proof publication is append-only. Its one-based task positions are stable across exit updates.
    // MetaServer admits this proof only after observing released predecessor TaskWindows.
    // Never ask a Worker to cancel a predecessor again or rewrite its exit under the successor token.
    static List<IssuedAttempt> pending(ShuffleRecoveryEvidence evidence, ExecutionAnchor claim, int after) {
        var page = new java.util.ArrayList<IssuedAttempt>();
        for (int i = after; i < evidence.getTasksCount() && page.size() < PAGE_SIZE; i++) {
            var row = evidence.getTasks(i);
            var event = MetaShuffleIssuances.decode(row);
            if (!event.queryId().equals(claim.executionId()) || event.issuance().fencingToken() > claim.fencingToken()) {
                throw new SecurityException("Original read drain identity changed");
            }
            if (event.issuance().fencingToken() < claim.fencingToken()) continue;
            if (!event.context().coordinatorId().equals(claim.ownerId())
                    || !event.issuance().ownerIncarnation().equals(claim.ownerIncarnation())
                    || !MetaShuffleIssuances.matchesPhase(evidence, row)) {
                throw new SecurityException("Recovered task is outside the selected read grant");
            }
            if (row.getExitReceipt().isEmpty()) page.add(new IssuedAttempt(i + 1L, event));
            else if (!MetaShuffleIssuances.validExit(row, row.getExitReceipt(), false)) {
                throw new SecurityException("Recovered task exit differs from its admission");
            }
        }
        return List.copyOf(page);
    }

    @Override
    public boolean retainTaskDrains(ExecutionAnchor claim, List<DrainReceipt> receipts) {
        if (receipts.isEmpty() || receipts.size() > PAGE_SIZE) throw new IllegalArgumentException("Invalid drain page");
        synchronized (exitLocks[Math.floorMod(claim.executionId().hashCode(), exitLocks.length)]) {
            var client = select(claim);
            if (!client.recovering() || client.empty() || client.terminal()) return false;
            var original = client.evidence();
            var update = original.toBuilder();
            var seen = new HashSet<Long>();
            for (var exit : receipts) {
                if (!seen.add(exit.rowId()) || exit.rowId() > original.getTasksCount()) return false;
                int index = Math.toIntExact(exit.rowId() - 1);
                var row = original.getTasks(index);
                var event = MetaShuffleIssuances.decode(row);
                var receipt = ByteString.copyFrom(exit.encoded());
                if (!event.queryId().equals(claim.executionId())
                        || !event.context().coordinatorId().equals(claim.ownerId())
                        || !event.issuance().ownerIncarnation().equals(claim.ownerIncarnation())
                        || event.issuance().fencingToken() != claim.fencingToken()
                        || !MetaShuffleIssuances.matchesPhase(original, row)
                        || !MetaShuffleIssuances.validExit(row, receipt, false)
                        || !row.getExitReceipt().isEmpty() && !row.getExitReceipt().equals(receipt)) return false;
                update.setTasks(index, row.toBuilder().setExitReceipt(receipt));
            }
            var next = update.build();
            if (!next.equals(original)) client.publish(next);
            return true;
        }
    }

    @Override
    public RecoveredTaskDrainOutcome confirmRecoveredTaskDrains(ExecutionAnchor claim) {
        // A retry must never infer terminal SQL from local inactivity. A joined result owns
        // terminal publication, and only its validated immutable proof permits cleanup.
        return confirmJoinedResultDrains(claim);
    }

    final UUID sealJoinedResult(ExecutionAnchor claim, String tenant, QueryAcceptanceRequest request,
            boolean successful) {
        var client = select(claim);
        if (recovery == null || !client.admission().equals(admission(tenant, request))
                || joinedExit(claim, client, false, successful) != RecoveredTaskDrainOutcome.CONFIRMED) {
            throw new IllegalStateException("Original read still requires its exact joined exits");
        }
        seal.accept(claim);
        return client.event();
    }

    @Override
    public RecoveredTaskDrainOutcome confirmJoinedResultDrains(ExecutionAnchor claim) {
        return joinedExit(claim, select(claim), true, false);
    }

    private static RecoveredTaskDrainOutcome joinedExit(ExecutionAnchor claim, ShuffleProofClient client,
            boolean requireTerminal, boolean successful) {
        if (!client.recovering()) return RecoveredTaskDrainOutcome.LOST_CLAIM;
        if (client.empty()) return RecoveredTaskDrainOutcome.NO_SQL_EVIDENCE;
        if (requireTerminal && !client.terminal()) return RecoveredTaskDrainOutcome.PENDING_RECEIPTS;
        var original = client.evidence();
        try {
            var observed = checkpoint(client, original);
            // A failed adaptive compute can terminate before the result cohort exists.
            // Only the exact issued compute and a complete set of physical exits can close it.
            if (original.getResultIntent().isEmpty()) {
                if (successful || original.getAdaptiveIntent().isEmpty()) {
                    return RecoveredTaskDrainOutcome.MISSING_ISSUANCE;
                }
                var adaptive = OriginalAdaptiveShuffleIntent.decode(original.getAdaptiveIntent().toByteArray());
                if (!adaptive.queryId().equals(claim.executionId()) || adaptive.fence() != claim.fencingToken()
                        || !adaptive.ownerId().equals(claim.ownerId())
                        || !adaptive.incarnation().equals(claim.ownerIncarnation())
                        || stage(observed, adaptive.stageId()).size() != adaptive.partitions().size()
                        || !MetaShuffleIssuances.allExited(original, adaptive.stageId(), false)
                        || original.getTasksList().stream().anyMatch(row -> MetaShuffleIssuances.decode(row)
                                .issuance().fencingToken() == claim.fencingToken()
                                && !MetaShuffleIssuances.matchesPhase(original, row))) {
                    return RecoveredTaskDrainOutcome.PENDING_RECEIPTS;
                }
                return RecoveredTaskDrainOutcome.CONFIRMED;
            }
            var intent = OriginalResultReadIntent.decode(original.getResultIntent().toByteArray());
            if (!intent.queryId().equals(claim.executionId()) || intent.fence() != claim.fencingToken()
                    || !intent.coordinatorId().equals(claim.ownerId())
                    || !intent.incarnation().equals(claim.ownerIncarnation())
                    || !OriginalResultEvidence.exactReservedSeals(intent, stage(observed, intent.stageId()))
                    || !MetaShuffleIssuances.allExited(original, intent.stageId(), false)) {
                return RecoveredTaskDrainOutcome.PENDING_RECEIPTS;
            }
            if (!original.getAdaptiveIntent().isEmpty()) {
                var adaptive = OriginalAdaptiveShuffleIntent.decode(original.getAdaptiveIntent().toByteArray());
                var tasks = stage(observed, adaptive.stageId());
                if (tasks.size() != adaptive.partitions().size()
                        || !MetaShuffleIssuances.allExited(original, adaptive.stageId(), true)) {
                    return RecoveredTaskDrainOutcome.PENDING_RECEIPTS;
                }
            }
            return RecoveredTaskDrainOutcome.CONFIRMED;
        } catch (IOException invalid) {
            throw new IllegalStateException("Invalid original Shuffle exit evidence", invalid);
        }
    }
}
