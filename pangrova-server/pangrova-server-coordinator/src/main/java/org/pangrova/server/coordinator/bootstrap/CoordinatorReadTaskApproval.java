package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.ReadTaskApproval;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.ReadTaskWindow;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.LanceOrdinaryAdmission;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.transport.http.tls.PemMutualTls;

import java.io.IOException;
import java.nio.file.Files;
import java.security.GeneralSecurityException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.function.Function;
import java.util.regex.Pattern;

/** Issue a short-lived selection for one retained read or managed INSERT on its original Coordinator. */
record CoordinatorReadTaskApproval(CoordinatorTaskTracker tasks, NativeWriteCommitTracker writes,
        Function<String, QueryStateMachine> states, CoordinatorReadTaskWindows windows,
        java.util.function.Supplier<java.util.OptionalLong> maintenance,
        MetaCatalogDeploymentProjection catalogs, org.pangrova.coordinator.transport.ShuffleTlsConfig tls,
        java.util.function.BiFunction<org.pangrova.connector.api.query.ConnectorQueryAuthority,
                org.pangrova.connector.api.metadata.SelectedTableRead,
                org.pangrova.coordinator.materialization.MaterializationReadPins.Pin> materializationPins) {
    CoordinatorReadTaskApproval(CoordinatorTaskTracker tasks, NativeWriteCommitTracker writes,
            Function<String, QueryStateMachine> states, CoordinatorReadTaskWindows windows,
            java.util.function.Supplier<java.util.OptionalLong> maintenance,
            MetaCatalogDeploymentProjection catalogs, org.pangrova.coordinator.transport.ShuffleTlsConfig tls) {
        this(tasks, writes, states, windows, maintenance, catalogs, tls, null);
    }

    CoordinatorReadTaskApproval(CoordinatorTaskTracker tasks, NativeWriteCommitTracker writes,
            Function<String, QueryStateMachine> states, CoordinatorReadTaskWindows windows,
            java.util.function.Supplier<java.util.OptionalLong> maintenance) {
        this(tasks, writes, states, windows, maintenance, null, null);
    }

    CoordinatorReadTaskApproval(CoordinatorTaskTracker tasks, NativeWriteCommitTracker writes,
            Function<String, QueryStateMachine> states, CoordinatorReadTaskWindows windows) {
        this(tasks, writes, states, windows, java.util.OptionalLong::empty);
    }

    private static final Pattern COUNT = Pattern.compile(
            "SELECT +COUNT *\\( *\\* *\\) +FROM +([a-z_][a-z_0-9]*\\.[a-z_][a-z_0-9]*\\.[a-z_][a-z_0-9]*)",
            Pattern.CASE_INSENSITIVE);

    static boolean blobSource(TaskRequest task) {
        var lance = task.getExecutionOptions().getWrite().getOutputBinding().getLance();
        return task.getTaskKind() == TaskKind.TASK_KIND_WRITE
                && (lance.hasOriginalInputAllocation() || lance.hasOriginalInputTask());
    }

    /** Only the exact accepted foreground statement can register or dispatch a Blob source partition. */
    MetaLanceInsert blob(CoordinatorMetaRuntime runtime, SubmitTaskRequest request) {
        var task = request.taskRequest();
        OriginalArrowInputTaskPlan.require(task);
        var id = task.getAttempt().getQueryOrJobId();
        var state = states.apply(id);
        var event = MetaReadAdmission.requireIssued(state, tasks, request);
        var pending = writes.peekWriteState(id);
        if (!state.hasJournalPublisher() || pending == null || pending.cdcSource() != null || pending.copyFile() != null
                || !("INSERT".equals(pending.allocationIntent().sqlWriteMode())) || task.hasCdcIngest()
                || task.hasWorkerLocalCopyInput() || task.getWorkerLocalStorageBindingsCount() != 0
                || LanceOrdinaryAdmission.isOrdinary(task)
                || !(writes.managedApproval(id, pending) instanceof ManagedInsertAuthority.BlobExtentApproval approval)
                || !approval.receipt().equals(pending.authorizationReceipt())) {
            throw new SecurityException("Expected the original managed Blob INSERT");
        }
        var authority = writes.requireStatementAuthority(id, pending);
        var security = task.getSecurity();
        var grant = state.journalGrant();
        var commitment = state.journalAcceptanceSha256(event);
        if (authority instanceof MetaRetainedFileAdmission file) {
            var accepted = file.originalRequest();
            if (!(approval instanceof ManagedInsertAuthority.BlobAppendApproval)
                    || approval.retainedFileAuthority().orElse(null) != file
                    || !task.getExecutionOptions().getWrite().getOutputBinding().getLance()
                            .getOriginalInputAllocation().hasRetainedFile()
                    || event.acceptance() == null
                    || !accepted.idempotencyKeyDigest().equals(event.acceptance().idempotencyKeyDigest())) {
                throw new SecurityException("FILE input differs from the original foreground acceptance");
            }
            requireInsertAcceptance(event, grant, file.binding(), security.getTenantId(), security.getPrincipal(),
                    accepted.requestFingerprint(), commitment);
        } else {
            var session = writes.requireAdmission(id, pending);
            if (authority != session || approval.retainedFileAuthority().isPresent()) {
                throw new SecurityException("Blob write lost its original SQL admission");
            }
            requireInsertAcceptance(event, grant, CoordinatorMetaSqlSessionAdmission.initialQueryEvent(session),
                    security.getTenantId(), security.getPrincipal(), session.scopedRequestFingerprint(), commitment);
        }
        var owner = MetaLanceInsert.accepted(approval);
        var limit = Instant.ofEpochMilli(Math.min(task.getDeadlineEpochMs(), Instant.now().plusSeconds(5).toEpochMilli()));
        var workflow = MetaCallDeadline.start(limit, Duration.ofSeconds(5));
        runtime.requireConfirmedReady(workflow);
        approvalExpiry(grant, runtime.currentReadOwner(id, limit, workflow), limit);
        if (states.apply(id) != state || event != MetaReadAdmission.requireIssued(state, tasks, request)) {
            throw new SecurityException("Original Blob acceptance changed");
        }
        return owner;
    }

    boolean managedInsert(TaskRequest task) {
        if (blobSource(task)) return false;
        return LanceOrdinaryAdmission.isOrdinary(task)
                || task.getTaskKind() == TaskKind.TASK_KIND_WRITE && writes.managedInserts().isPresent();
    }

    static boolean paimonInsert(TaskRequest task) {
        return task.getTaskKind() == TaskKind.TASK_KIND_WRITE
                && "paimon".equals(task.getExecutionOptions().getWrite().getOutputBinding()
                        .getConnector().getCatalog().getConnectorProvider());
    }

    /** Reconstruct the same original SDK inventory used by dispatch, never the incoming event's projection. */
    TaskStateEvent issuance(SubmitTaskRequest request, WorkerInfo worker) {
        var task = request.taskRequest();
        if (!paimonInsert(task)) {
            var partitions=MetaManagedInsert.partitionedOriginal(writes,task);
            return partitions.isEmpty()?tasks.issuanceFact(request,worker):tasks.issuanceFact(request,worker,
                    new org.pangrova.protocol.catalog.OriginalSdkWriteAdmission.Iceberg(partitions.orElseThrow()));
        }
        var query = task.getAttempt().getQueryOrJobId();
        var selected = MetaPaimonInsert.accepted(writes, query, writes.peekWriteState(query));
        return tasks.issuanceFact(request, worker, selected.allocation(task));
    }

    org.pangrova.protocol.catalog.PaimonInsertRoster.Issued paimonMember(SubmitTaskRequest request, TaskStateEvent event) {
        var task = request.taskRequest();
        var pending = writes.peekWriteState(event.queryId());
        var admitted = MetaPaimonInsert.accepted(writes, event.queryId(), pending).allocation(task);
        if (admitted.allocation().requiresExclusiveWriter()
                || !admitted.allocation().allocationSha256().equals(event.issuance().physicalWrite().allocationSha256())) {
            throw new SecurityException("Exclusive or changed Paimon SDK allocation in ordinary cohort");
        }
        return org.pangrova.protocol.catalog.PaimonInsertRoster.Issued.of(
                org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(task), admitted.allocation().allocationSha256(),
                Sha256Digests.sha256Hex(pending.writeOutputBinding()));
    }

    void reserve(CoordinatorMetaRuntime runtime, SubmitTaskRequest request, TaskAdmissionSealRequest seal,
            WorkerInfo worker, TaskStateEvent event) {
        reserve(runtime, request, seal, worker, event, null, 0);
    }

    void reserve(CoordinatorMetaRuntime runtime, SubmitTaskRequest request, TaskAdmissionSealRequest seal,
            WorkerInfo worker, TaskStateEvent event, CoordinatorReadTaskWindows.PaimonGroup group, int ordinal) {
        var limit = Instant.ofEpochMilli(Math.min(seal.getDeadlineEpochMs(), Instant.now().plusSeconds(5)
                .toEpochMilli()));
        var workflow = MetaCallDeadline.start(limit, Duration.ofSeconds(5));
        runtime.requireConfirmedReady(workflow);
        if (request.taskRequest().getTaskKind() == TaskKind.TASK_KIND_CDC_INGEST) {
            reserveCdc(runtime, request.taskRequest(), seal, worker, event, limit, workflow);
            return;
        }
        var state = states.apply(seal.getAttempt().getQueryOrJobId());
        var embedding = MetaEmbeddingTask.select(runtime, worker, request.taskRequest(), limit, workflow);
        var chosen = select(state, request, seal, worker, embedding);
        var source = chosen.source();
        String commitment = chosen.commitment();
        var original = state.journalGrant();
        var current = runtime.currentReadOwner(original.executionId(), limit, workflow);
        var expires = approvalExpiry(original, current, limit);
        workflow.limit(expires);
        var recovery = runtime.taskWindows(CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS);
        if (!source.originalMaterializationWriter() && (group == null || ordinal == 0)) recovery.requireUnopened(original.executionId(),
                group == null ? source.id() : org.pangrova.protocol.catalog.PaimonInsertRoster.WINDOW, 1, expires);
        runtime.requireConfirmedReady(workflow);
        try {
            if (group != null && (source != ReadTaskWindow.Source.paimonInsert()
                    || !group.roster.member(ordinal).equals(paimonMember(request,event)))) throw new SecurityException("Changed Paimon writer");
            var approval = signed(runtime, request.taskRequest(), seal, worker, group == null ? chosen.selection()
                    : chosen.selection().concat(group.roster.extension(ordinal)),
                    commitment, expires, group != null);
            var reservedSource = source.originalMaterializationWriter() ? source.bindDependencyApproval(approval) : source;
            if (source.originalMaterializationWriter())
                recovery.requireUnopened(original.executionId(), reservedSource.id(), 1, expires);
            runtime.requireConfirmedReady(workflow);
            if (!Instant.now().isBefore(expires) || !chosen.same(select(state, request, seal, worker, embedding))) {
                throw new IllegalStateException("Original task admission expired during selection");
            }
            var expiry = approvalExpiry(original, current, Instant.ofEpochMilli(seal.getDeadlineEpochMs()));
            var permit = new CoordinatorReadTaskWindows.Permit(approval, event, workflow, expires, () -> {
                runtime.requireConfirmedReady(workflow);
                if (!Instant.now().isBefore(expires) || states.apply(event.queryId()) != state
                        || !chosen.same(select(state, request, seal, worker, embedding))) {
                    throw new IllegalStateException("Lost original task acceptance before send");
                }
            });
            windows.reserve(runtime, recovery, reservedSource, seal, request.taskRequest().getSecurity().getTenantId(),
                    expiry, permit, group, ordinal);
        } catch (IOException | GeneralSecurityException failure) {
            throw new IllegalStateException("Cannot prepare original Coordinator task approval", failure);
        }
    }

    private static ByteString signed(CoordinatorMetaRuntime runtime, TaskRequest task, TaskAdmissionSealRequest seal,
            WorkerInfo worker, ByteString selection, String commitment, Instant expires)
            throws IOException, GeneralSecurityException {
        return signed(runtime,task,seal,worker,selection,commitment,expires,false);
    }

    private static ByteString signed(CoordinatorMetaRuntime runtime, TaskRequest task, TaskAdmissionSealRequest seal,
            WorkerInfo worker, ByteString selection, String commitment, Instant expires, boolean paimonCohort)
            throws IOException, GeneralSecurityException {
        var enrollment = runtime.readCoordinatorEnrollment(expires);
        var settings = runtime.settings();
        var subject = task.getSecurity();
        try (var input = Files.newInputStream(settings.certificateChain())) {
            var leaf = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
            var digest = ByteString.copyFrom(Sha256Digests.sha256().digest(leaf.getEncoded()));
            if (!digest.equals(enrollment.getCertificateSha256())) {
                throw new IllegalStateException("Task approval requires the enrolled Coordinator certificate");
            }
            return ReadTaskApproval.sign(selection, runtime.rootRoute(), seal,
                    new SourceIssuerIntentCodec.Owner(subject.getTenantId(), subject.getPrincipal()),
                    commitment, worker.workerId(), enrollment.getEnrollmentRevision(),
                    expires, leaf, PemMutualTls.privateKey(settings.privateKey()), paimonCohort);
        }
    }

    static ByteString generation(CoordinatorMetaRuntime runtime, TaskRequest task,
            TaskAdmissionSealRequest seal, WorkerInfo worker) {
        var expires = Instant.ofEpochMilli(seal.getDeadlineEpochMs());
        var limit = Instant.ofEpochMilli(Math.min(seal.getDeadlineEpochMs(), Instant.now().plusSeconds(5).toEpochMilli()));
        var workflow = MetaCallDeadline.start(limit, Duration.ofSeconds(5));
        runtime.requireConfirmedReady(workflow);
        var selected = runtime.generationJobs().selection(task, limit, workflow);
        try {
            var signature = signed(runtime, task, seal, worker, selected.prefix(), selected.submissionSha256(), expires);
            runtime.requireConfirmedReady(workflow);
            return signature;
        } catch (IOException | GeneralSecurityException failure) {
            throw new IllegalStateException("Generation task signing failed", failure);
        }
    }

    private void reserveCdc(CoordinatorMetaRuntime runtime, TaskRequest task, TaskAdmissionSealRequest seal,
            WorkerInfo worker, TaskStateEvent event, Instant limit, MetaCallDeadline workflow) {
        long term = maintenance.get().orElseThrow();
        var original = runtime.currentReadOwner(event.queryId(), limit, workflow);
        var owner = seal.getAttempt().getExecutionOwner();
        if (!original.executionId().equals(seal.getAttempt().getQueryOrJobId())
                || !original.ownerId().equals(owner.getOwnerId())
                || !original.ownerIncarnation().equals(owner.getOwnerIncarnation())
                || original.fencingToken() != owner.getFencingToken()) {
            throw new IllegalStateException("Event submission differs from its execution anchor");
        }
        var selected = task.getCdcIngest().hasRealtimeOutput() ? null : runtime.cdcIssuance().take(seal, term);
        var source = selected == null ? ReadTaskWindow.Source.realtimeEvent(task)
                : ReadTaskWindow.Source.icebergCdc(task);
        var recovery = runtime.taskWindows(CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS);
        var expires = selected == null ? approvalExpiry(original, original, limit)
                : approvalExpiry(selected.grant().anchor(), original,
                        selected.expiresAt().isBefore(limit) ? selected.expiresAt() : limit);
        workflow.limit(expires);
        recovery.requireUnopened(original.executionId(), source.id(), 1, expires);
        var commitment = selected == null ? runtime.streamDefinitions().eventSlots().admit(
                task, runtime.sourceActor(expires), term, expires, workflow)
                : selected.grant().initial().acceptanceSha256();
        Runnable current = () -> {
            runtime.requireConfirmedReady(workflow);
            if (maintenance.get().orElse(0) != term) throw new IllegalStateException("Lost event maintenance term");
            approvalExpiry(original, runtime.currentReadOwner(event.queryId(), expires, workflow), expires);
        };
        current.run();
        try {
            var selection = selected == null ? org.pangrova.protocol.catalog.RealtimeEventAdmission.selection(term)
                    : selected.selection();
            var approval = signed(runtime, task, seal, worker, selection, commitment, expires);
            var permit = new CoordinatorReadTaskWindows.Permit(approval, event, workflow, expires, current);
            var expiry = approvalExpiry(original, original, Instant.ofEpochMilli(seal.getDeadlineEpochMs()));
            windows.reserve(runtime, recovery, source, seal, task.getSecurity().getTenantId(), expiry, permit);
        } catch (IOException | GeneralSecurityException failure) {
            throw new IllegalStateException("Cannot seal original event dispatch", failure);
        }
    }

    private record Selection(String commitment, ByteString selection, ReadTaskWindow.Source source) {
        boolean same(Selection other) {
            return commitment.equals(other.commitment) && selection.equals(other.selection)
                    && source.id().equals(other.source.id()) && source.samePartitionInventory(other.source);
        }
    }

    private Selection select(QueryStateMachine state, SubmitTaskRequest request, TaskAdmissionSealRequest seal,
            WorkerInfo worker, ByteString embedding) {
        var task = request.taskRequest();
        if (state != null && state.hasJoinedTerminal()
                && !org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(task)) {
            throw new SecurityException("Recovered read cannot start a new source");
        }
        if (!managedInsert(task) && !task.getSplitsList().isEmpty() && task.getSplits(0).hasIcebergExactTableRoot()
                && !org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(task) && embedding.isEmpty()
                && org.pangrova.protocol.catalog.IcebergProjectedTask.candidate(task)
                && state.requireSelectedReadPlan() instanceof MetaProjectedStage.Evidence e) {
            if(!embedding.isEmpty()||org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(task)
                    || !CanonicalTaskAdmissionSeals.create(task).equals(seal)
                    || !Sha256Digests.sha256Hex(task.getSubstraitPlan().toByteArray()).equals(e.planSha256()))
                throw new SecurityException("Projected read lost its original physical task");
            var stage=e.stage();var event=MetaReadAdmission.require(state,tasks,request);
            var originals=stage.splits().stream().map(org.pangrova.coordinator.query.execution.split.QuerySplit::data)
                    .collect(java.util.stream.Collectors.toSet());
            if(!event.sql().equals(stage.sql())||originals.size()!=task.getSplitsCount()
                    ||!originals.equals(java.util.Set.copyOf(task.getSplitsList())))throw new SecurityException("Changed original projected input roster");
            var physical=org.pangrova.protocol.catalog.IcebergProjectedTask.inspect(task);
            if(physical.spatial()!=stage.query().spatial()||physical.index().isPresent()!=stage.index().isPresent()
                    || physical.index().isPresent() && (!physical.index().orElseThrow().id().equals(stage.index().orElseThrow().id())
                    ||physical.index().orElseThrow().generation()!=stage.index().orElseThrow().generation()))
                throw new SecurityException("Changed original projected index");
            var commitment=state.journalAcceptanceSha256(event);
            return new Selection(commitment,ReadTaskApproval.projected(stage.target(),stage.input(),task,event.sql(),
                    stage.index().flatMap(org.pangrova.metastore.client.IndexAuthorityClient.Row::activeRevision).orElse(0L)),
                    ReadTaskWindow.Source.projected(task));
        }
        if (org.pangrova.protocol.catalog.NativeTextTaskEvidence.candidate(task)) {
            if (managedInsert(task) || !embedding.isEmpty() || org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(task)
                    || !(state.requireSelectedReadPlan() instanceof MetaNativeAnnStage.Evidence evidence)
                    || !CanonicalTaskAdmissionSeals.create(task).equals(seal)) throw new SecurityException("Text read lacks its original held SELECT");
            var event=MetaReadAdmission.require(state,tasks,request);var commitment=state.journalAcceptanceSha256(event);
            return new Selection(commitment,MetaNativeTextApproval.select(evidence,task,event,commitment),ReadTaskWindow.Source.nativeText(task.getSplits(0)));
        }
        if (org.pangrova.protocol.catalog.NativeAnnTaskEvidence.candidate(task)) {
            if (managedInsert(task) || !embedding.isEmpty() || org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(task)
                    || !(state.requireSelectedReadPlan() instanceof MetaNativeAnnStage.Evidence evidence)
                    || !CanonicalTaskAdmissionSeals.create(task).equals(seal)) {
                throw new SecurityException("Native ANN requires the original independently issued read");
            }
            var event=MetaReadAdmission.require(state,tasks,request);
            var commitment=state.journalAcceptanceSha256(event);
            return new Selection(commitment,MetaNativeAnnApproval.select(evidence,task,event,commitment),
                    ReadTaskWindow.Source.nativeAnn(task.getSplits(0)));
        }
        if (org.pangrova.protocol.catalog.MaterializationReaderTaskContract.isCandidate(task)) {
            if (managedInsert(task) || !embedding.isEmpty()
                    || org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(task)) {
                throw new SecurityException("Private reader cannot substitute a write or remote Shuffle grant");
            }
            return materializationReader(state, request, seal);
        }
        if (org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(task)) {
            MetaShuffleReadSet.Inputs evidence;
            String commitment;
            if (state != null && state.hasJoinedTerminal()) {
                evidence = MetaReadAdmission.requireJoinedConsumer(state, tasks, request);
                commitment = state.joinedAcceptanceSha256();
            } else {
                var admission = MetaReadAdmission.require(state, tasks, request);
                evidence = MetaShuffleReadSet.require(state.requireSelectedReadPlan(), task);
                commitment = state.journalAcceptanceSha256(admission);
            }
            if (!embedding.isEmpty()
                    || !CanonicalTaskAdmissionSeals.create(task).equals(seal)
                    || task.getExchangeInputsCount() == 0
                            && !Sha256Digests.sha256Hex(task.getSubstraitPlan().toByteArray())
                            .equals(evidence.planSha256())) {
                throw new SecurityException("Changed remote Shuffle source or purpose");
            }
            var selection = evidence.approval(task, transportLeaf(worker), worker.copyTaskTlsPort());
            return new Selection(commitment, selection, ReadTaskWindow.Source.remoteShuffle(task));
        }
        if (managedInsert(task)) return insert(state, request, seal);
        if (!embedding.isEmpty()) {
            var event = MetaReadAdmission.require(state, tasks, request);
            MetaEmbeddingTask.requireOriginal(event.sql(), task, seal);
            return new Selection(state.journalAcceptanceSha256(event), embedding, ReadTaskWindow.Source.EMBEDDING);
        }
        if(org.pangrova.protocol.catalog.DatasetBlobFlightTask.candidate(task)){
            if(!(state.requireDatasetFlight() instanceof MetaDatasetBlobRead.FlightPlan plan))throw new SecurityException("Missing Dataset Flight original");
            var event=MetaReadAdmission.requireIssued(state,tasks,request);
            var fingerprint=SourceIssuerIntentCodec.scopedRequestCommitment(new SourceIssuerIntentCodec.Owner(plan.tenant(),plan.principal()),
                    new SourceIssuerIntentCodec.Ordinary(),java.util.HexFormat.of().formatHex(plan.original().requestFingerprint().toByteArray()));
            if(!state.hasJournalPublisher() || event.acceptance()==null || !event.acceptance().principal().equals(plan.principal())
                    || !event.acceptance().requestFingerprint().equals(fingerprint))throw new SecurityException("Changed original authenticated Dataset Flight request");
            return new Selection(state.journalAcceptanceSha256(event),plan.approve(task,seal,worker),ReadTaskWindow.Source.DATASET_BLOB_FLIGHT);
        }
        if (task.getSplitsCount() == 0) {
            var admission = MetaTableFreeReadTask.requireOriginal(state, tasks, request, seal);
            return new Selection(state.journalAcceptanceSha256(admission), ByteString.EMPTY,
                    ReadTaskWindow.Source.TABLE_FREE);
        }
        if (state.requireSelectedReadPlan() instanceof MetaOrdinaryDatasetScan scan) {
            var event=MetaReadAdmission.requireIssued(state,tasks,request);
            var key=scan.pin().dataset();
            String raw=org.pangrova.protocol.catalog.DatasetSnapshotRequest.fingerprint(key.tenant(),key.catalog(),key.schema(),
                    key.dataset(),key.version(),java.util.HexFormat.of().formatHex(scan.pin().manifest().toByteArray()));
            var expected=SourceIssuerIntentCodec.scopedRequestCommitment(
                    new SourceIssuerIntentCodec.Owner(key.tenant(),scan.selected().principal()),
                    new SourceIssuerIntentCodec.Ordinary(),raw);
            String accepted=state.journalAcceptanceSha256(event);
            if(!state.hasJournalPublisher()||event.acceptance()==null||!expected.equals(event.acceptance().requestFingerprint())
                    ||!scan.pin().acceptance().equals(com.google.protobuf.ByteString.fromHex(accepted))
                    ||!scan.selected().principal().equals(event.acceptance().principal()))throw new SecurityException("Changed original Dataset scan acceptance");
            return new Selection(accepted,scan.approve(task,seal,worker),ReadTaskWindow.Source.DATASET_SNAPSHOT_SCAN);
        }
        if (state.requireSelectedReadPlan() instanceof MetaPaimonReadEvidence paimon) {
            var pin=paimon.qualityPin();
            if(pin.isPresent()) {
                MetaReadAdmission.requireIssued(state,tasks,request);
                var original=pin.orElseThrow().request();
                var manual=MetaQualityRead.current(state,states).orElseThrow();
                if(!manual.child().executionId().equals(original.childExecution())
                        || !manual.acceptanceSha256().equals(original.original().acceptance())
                        || manual.request().ruleId()!=original.ruleId() || manual.ruleRevision()!=original.ruleRevision())
                    throw new SecurityException("Changed original Paimon quality child");
                int purpose=original.stage()==org.pangrova.metastore.client.PaimonQualityReaderClient.Stage.COUNTS?1:2;
                return new Selection(manual.acceptanceSha256(),paimon.approve(task,seal),
                        ReadTaskWindow.Source.paimonQuality(task,purpose,original.expressionSha256()));
            }
            var admission = MetaReadAdmission.require(state, tasks, request);
            return new Selection(state.journalAcceptanceSha256(admission),
                    paimon.approve(task, seal), ReadTaskWindow.Source.paimonRead(task));
        }
        if(state.requireSelectedReadPlan() instanceof MetaQualityLanceEvidence quality){
            MetaReadAdmission.requireIssued(state,tasks,request);
            var proof=MetaQualityRead.current(state,states).orElseThrow();
            if(!proof.equals(quality.manual()))throw new SecurityException("Changed original Lance quality child");
            var i=quality.pin().request();
            int purpose=i.stage()==org.pangrova.metastore.client.LanceQualityReaderClient.Stage.COUNTS?1:2;
            return new Selection(proof.acceptanceSha256(),quality.approve(task,seal),ReadTaskWindow.Source.lanceQuality(task,purpose,i.expressionSha256()));
        }
        if(state.requireSelectedReadPlan() instanceof MetaOrdinaryLanceEvidence ordinary){
            var admission=MetaReadAdmission.require(state,tasks,request);
            return new Selection(state.journalAcceptanceSha256(admission),ordinary.approve(task,seal),ReadTaskWindow.Source.ordinaryScalarLance(task));
        }
        if(state.requireSelectedReadPlan() instanceof MetaProtectedLanceEvidence protectedRead){
            var admission=MetaReadAdmission.require(state,tasks,request);
            return new Selection(state.journalAcceptanceSha256(admission),protectedRead.approve(task,seal),ReadTaskWindow.Source.protectedLance(task));
        }
        if (state.requireSelectedReadPlan() instanceof MetaExternalLanceEvidence registered) {
            var admission = MetaReadAdmission.require(state, tasks, request);
            return new Selection(state.journalAcceptanceSha256(admission),
                    registered.approve(task, seal, worker), ReadTaskWindow.Source.externalLance(task));
        }
        var evidence = MetaIcebergReadEvidence.require(state);
        var target = evidence.target();
        var digest = Sha256Digests.sha256().digest(task.getSubstraitPlan().toByteArray());
        if (!HexFormat.of().formatHex(digest).equals(evidence.planSha256())
                || task.getSplitsCount() != 1 || !task.getSplits(0).equals(evidence.split())
                || !CanonicalTaskAdmissionSeals.create(task).equals(seal)) {
            throw new IllegalStateException("Lost the original Iceberg query, split or plan");
        }
        if (evidence.quality().isPresent()) {
            MetaReadAdmission.requireIssued(state, tasks, request);
            var quality = evidence.quality().orElseThrow();
            if (!MetaQualityRead.current(state, states).orElseThrow().equals(quality.selection())) {
                throw new SecurityException("Changed manual quality owner");
            }
            return new Selection(quality.child().acceptanceSha256(),
                    ReadTaskApproval.quality(target, evidence.input(), task, quality.child(),
                            quality.purpose(), quality.expressionSha256()),
                    ReadTaskWindow.Source.quality(evidence.split(), quality.purpose()));
        }
        var admission = MetaReadAdmission.require(state, tasks, request);
        if(evidence.index().isPresent()) {
            var index=evidence.index().orElseThrow();
            index.requireSql(admission.sql());
            var actual=org.pangrova.protocol.catalog.IcebergScalarTaskContract.inspect(task);
            if(!actual.id().equals(index.id()) || actual.generation()!=index.generation()
                    || !actual.field().equals(index.field()) || actual.value()!=index.value()) {
                throw new SecurityException("Original scalar query, plan or artifact was replaced");
            }
            return new Selection(state.journalAcceptanceSha256(admission),
                    ReadTaskApproval.indexedIceberg(target,evidence.input(),task,index.epoch()),
                    ReadTaskWindow.Source.iceberg(evidence.split()));
        }
        var count = COUNT.matcher(admission.sql());
        if (!count.matches() || !count.group(1).equalsIgnoreCase(evidence.split().getSourceId())) {
            throw new IllegalStateException("Lost the original Iceberg COUNT");
        }
        return new Selection(state.journalAcceptanceSha256(admission),
                ReadTaskApproval.iceberg(target, evidence.input(), task),
                ReadTaskWindow.Source.iceberg(evidence.split()));
    }

    private ByteString transportLeaf(WorkerInfo worker) {
        var deployment = worker.shuffleDeployment();
        if (tls == null || worker.copyTaskTlsPort() <= 0 || deployment == null
                || !"REMOTE".equals(deployment.mode()) || !"pangrova".equals(deployment.provider())) {
            throw new SecurityException("Missing registered remote Shuffle transport");
        }
        try (var input = Files.newInputStream(tls.certificateChain())) {
            var leaf = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
            leaf.checkValidity();
            return ByteString.copyFrom(Sha256Digests.sha256().digest(leaf.getEncoded()));
        } catch (IOException | GeneralSecurityException failure) {
            throw new IllegalStateException("Cannot bind remote Shuffle transport", failure);
        }
    }

    private Selection materializationReader(QueryStateMachine state, SubmitTaskRequest request,
            TaskAdmissionSealRequest seal) {
        var event = MetaReadAdmission.requireIssued(state, tasks, request);
        var task = request.taskRequest();
        var evidence = MetaMaterializationReadEvidence.require(state);
        var context = evidence.context();
        if (!state.hasJournalPublisher() || event.acceptance() == null
                || !event.acceptance().principal().equals(context.pin.owner().principal())
                || !state.getTenantId().equals(context.pin.owner().tenant())
                || materializationPins == null || task.getSplitsCount() != 1
                || !evidence.splits().contains(task.getSplits(0))
                || !evidence.planSha256().equals(Sha256Digests.sha256Hex(task.getSubstraitPlan().toByteArray()))
                || !CanonicalTaskAdmissionSeals.create(task).equals(seal)) {
            throw new SecurityException("Private materialization task changed its original SDK plan or split");
        }
        var pin = materializationPins.apply(state.connectorAuthority(), evidence.selected());
        if (!pin.equals(context.pin) || !pin.owner().acceptanceSha256().equals(state.journalAcceptanceSha256(event))) {
            throw new SecurityException("Private materialization task changed its admitted owner pin");
        }
        var original = context.currentObservation();
        var selected = context.reselect();
        return new Selection(state.journalAcceptanceSha256(event),
                ReadTaskApproval.materializationReader(original, context.target, selected, task),
                ReadTaskWindow.Source.materializationReader(task.getSplits(0)));
    }

    private Selection insert(QueryStateMachine state, SubmitTaskRequest request, TaskAdmissionSealRequest seal) {
        var event = MetaReadAdmission.requireIssued(state, tasks, request);
        var task = request.taskRequest();
        if (!CanonicalTaskAdmissionSeals.create(task).equals(seal)) {
            throw new SecurityException("Changed managed INSERT task");
        }
        if (LanceOrdinaryAdmission.isOrdinary(task)) return ordinary(state, task, event);
        if (paimonInsert(task)) {
            return paimon(state, task, event);
        }
        if (org.pangrova.protocol.catalog.MaterializationTaskContract.isPrivateOutput(task)
                || task.getSplitsCount()>0) return materialization(state,task,event);
        var selected = MetaManagedInsert.requireOriginal(writes, event.queryId());
        var grant = task.getResourceGrant();
        if (grant.getSpillBytes() <= 0 || grant.getObjectStoreWriteBytes() <= 0
                || grant.getObjectStoreReadBytes() <= Math.multiplyExact(2L, selected.input().metadata().sizeBytes())) {
            throw new IllegalStateException("Managed INSERT lacks an exact spool and storage verification budget");
        }
        var admission = selected.admission();
        var binding = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
        var commitment = state.journalAcceptanceSha256(event);
        requireInsertAcceptance(event, state.journalGrant(), binding, selected.target(),
                admission.scopedRequestFingerprint(), commitment);
        var source=MetaManagedInsert.partitionedOriginal(writes,task).map(ReadTaskWindow.Source::partitionedIcebergInsert)
                .orElseGet(ReadTaskWindow.Source::icebergInsert);
        return new Selection(commitment, ReadTaskApproval.insert(selected.target(), selected.input(), task,
                selected.writeOutputSha256(), selected.authorizationSha256()).concat(source.partitionSelection(seal)), source);
    }

    private Selection materialization(QueryStateMachine state, TaskRequest task, QueryStateEvent event) {
        var write = writes.peekWriteState(event.queryId());
        if (write == null || write.copyFile() != null || write.cdcSource() != null
                || !"INSERT".equals(write.allocationIntent().sqlWriteMode())) {
            throw new SecurityException("Missing materialization writer");
        }
        var authority = writes.requireStatementAuthority(event.queryId(), write);
        var scheduled = authority instanceof MetaScheduledMaterializationRun run
                ? java.util.Optional.of(run) : java.util.Optional.<MetaScheduledMaterializationRun>empty();
        var session = authority instanceof org.pangrova.query.api.session.SqlSessionAdmission admitted
                ? java.util.Optional.of(admitted) : java.util.Optional.<org.pangrova.query.api.session.SqlSessionAdmission>empty();
        if (scheduled.isPresent()
                && state.scheduledMaterializationRefresh().orElse(null) != scheduled.orElseThrow()) {
            throw new SecurityException("Changed scheduled materialization authority");
        }
        var intent = scheduled.map(MetaScheduledMaterializationRun::refresh)
                .orElseGet(() -> CoordinatorMetaSqlSessionAdmission.requireRefresh(session.orElseThrow()));
        var refresh = (org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh) intent.operation();
        if (!(writes.managedApproval(event.queryId(), write) instanceof MetaManagedInsert.RefreshSelected approval)) {
            throw new SecurityException("Missing original refresh approval");
        }
        var grant=task.getResourceGrant();
        if (grant.getSpillBytes()<=0 || grant.getObjectStoreWriteBytes()<=0
                || !approval.receipt().equals(write.authorizationReceipt()) || approval.snapshotId()!=-1
                || !refresh.prepared().tableUuid().toString().equals(approval.tableUuid())
                || !approval.maintenanceStatementAuthority().equals(scheduled.map(value->
                        (org.pangrova.query.api.session.StatementAuthorityBinding)value))) {
            throw new SecurityException("Changed materialization output");
        }
        if (task.getSplitsCount()==0 && intent.dependency().isEmpty()) {
            if (intent.interval().isPresent()) {
                throw new SecurityException("An empty declaration cannot replace a retained materialization input");
            }
            scheduled.ifPresent(MetaScheduledMaterializationRun::requireHolder);
            var evidence=MetaEmptyMaterializationEvidence.require(state);
            var definition = scheduled.map(run -> run.requireOriginalFullPlan(intent))
                    .orElseGet(() -> CoordinatorMetaSqlSessionAdmission.requireMaterializationFullPlan(session.orElseThrow(), intent));
            definition.require(intent, task);
            var selected=evidence.selection();
            selected.recheckOriginal(state.connectorAuthority());
            var input=selected.original();
            if (!Sha256Digests.sha256Hex(task.getSubstraitPlan().toByteArray()).equals(evidence.planSha256())
                    || grant.getObjectStoreReadBytes()<=Math.addExact(refresh.metadata().revision().sizeBytes(),
                            input.metadata().sizeBytes())) {
                throw new SecurityException("Changed original empty materialization task");
            }
            var commitment=state.journalAcceptanceSha256(event);
            var binding = scheduled.map(MetaScheduledMaterializationRun::binding)
                    .orElseGet(() -> CoordinatorMetaSqlSessionAdmission.initialQueryEvent(session.orElseThrow()));
            var scoped = scheduled.map(MetaScheduledMaterializationRun::scopedRequestFingerprint)
                    .orElseGet(() -> session.orElseThrow().scopedRequestFingerprint());
            requireInsertAcceptance(event, state.journalGrant(), binding, selected.target(), scoped, commitment);
            var output=Sha256Digests.sha256Hex(write.writeOutputBinding());
            var authorization=org.pangrova.coordinator.query.task.write.ManagedInsertAuthority
                    .authorizationSha256(approval.receipt());
            return new Selection(commitment,ReadTaskApproval.emptyMaterialization(selected.target(),input,task,
                    intent,output,authorization),ReadTaskWindow.Source.emptyFullMaterialization(task,input,intent,output,authorization));
        }
        if(intent.interval().isPresent()){
            if(!(state.requireSelectedReadPlan() instanceof MetaIntervalMaterializationEvidence evidence)
                    ||!evidence.splits().equals(task.getSplitsList())
                    ||!Sha256Digests.sha256Hex(task.getSubstraitPlan().toByteArray()).equals(evidence.planSha256())
                    ||!evidence.interval().original().request().matches(intent))throw new SecurityException("Missing original complete interval stage");
            scheduled.ifPresent(run -> run.requireInterval(intent, evidence.interval()));
            var original=evidence.interval().original();evidence.interval().requireCurrent().run();
            var signedRoles=org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.roles(task);
            if(evidence.interval().plan().mode()==org.pangrova.connector.api.enums.ChangeSetMode.PARTITION_REPLACE){
                var predicate=signedRoles.partitionFilter().orElseThrow();
                if(signedRoles.keyedFilter().isPresent())throw new SecurityException("Changed original interval plan");
                var partition=org.pangrova.protocol.catalog.MaterializationPartitionComplement.requirePartition(
                        evidence.interval().plan().changedPartitions(),predicate.schema().getNamesList());
                org.pangrova.protocol.catalog.MaterializationPartitionComplement.require(predicate.plan(),predicate.condition(),predicate.schema(),partition);
            }else if(evidence.interval().plan().mode()==org.pangrova.connector.api.enums.ChangeSetMode.AFFECTED_KEY
                    ||evidence.interval().plan().mode()==org.pangrova.connector.api.enums.ChangeSetMode.CDC){
                if(signedRoles.partitionFilter().isPresent())throw new SecurityException("Changed original keyed interval plan");
                org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.requireKeyedPlan(
                        signedRoles,evidence.interval().plan().mode(),evidence.interval().grouped());
            }else if(signedRoles.partitionFilter().isPresent()||signedRoles.keyedFilter().isPresent())
                throw new SecurityException("Changed original APPEND plan");
            long metadataBytes=refresh.metadata().revision().sizeBytes();
            for(var endpoint:original.endpoints())metadataBytes=Math.addExact(metadataBytes,endpoint.metadata().revision().sizeBytes());
            if(grant.getObjectStoreReadBytes()<=metadataBytes)throw new SecurityException("Original interval metadata exceeds task budget");
            var commitment = state.journalAcceptanceSha256(event);
            var binding = scheduled.map(MetaScheduledMaterializationRun::binding)
                    .orElseGet(() -> CoordinatorMetaSqlSessionAdmission.initialQueryEvent(session.orElseThrow()));
            var scoped = scheduled.map(MetaScheduledMaterializationRun::scopedRequestFingerprint)
                    .orElseGet(() -> session.orElseThrow().scopedRequestFingerprint());
            requireInsertAcceptance(event, state.journalGrant(), binding, intent.scope().tenant(),
                    intent.scope().principal(), scoped, commitment);
            var output=Sha256Digests.sha256Hex(write.writeOutputBinding());
            var authorization=org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.authorizationSha256(approval.receipt());
            return new Selection(commitment,ReadTaskApproval.intervalMaterialization(task,intent,original,output,authorization),
                    ReadTaskWindow.Source.intervalMaterialization(task,original.request().digest(),intent.refreshOperationSha256(),
                            output,authorization,original.revision(),original.request().scope().minimumPublicationRevision()));
        }
        if(intent.dependency().isPresent()){
            if(materializationPins==null||!(state.requireSelectedReadPlan() instanceof MetaMaterializationReadEvidence evidence))
                throw new SecurityException("Missing original dependency task evidence");
            var dependency=evidence.context();var pin=materializationPins.apply(state.connectorAuthority(),evidence.selected());
            if(!pin.equals(dependency.pin)||dependency.request.dependency().isEmpty()||!task.getSplitsList().equals(evidence.splits())
                    ||!Sha256Digests.sha256Hex(task.getSubstraitPlan().toByteArray()).equals(evidence.planSha256())
                    ||grant.getObjectStoreReadBytes()<=Math.addExact(refresh.metadata().revision().sizeBytes(),dependency.input.metadata().sizeBytes()))
                throw new SecurityException("Changed complete original dependency source roster");
            scheduled.ifPresent(run -> run.requireDependency(intent, dependency.request));
            var selected=dependency.reselect();var observed=dependency.currentObservation();
            var commitment=state.journalAcceptanceSha256(event);
            var binding = scheduled.map(MetaScheduledMaterializationRun::binding)
                    .orElseGet(() -> CoordinatorMetaSqlSessionAdmission.initialQueryEvent(session.orElseThrow()));
            var scoped = scheduled.map(MetaScheduledMaterializationRun::scopedRequestFingerprint)
                    .orElseGet(() -> session.orElseThrow().scopedRequestFingerprint());
            requireInsertAcceptance(event,state.journalGrant(),binding,dependency.target,scoped,commitment);
            var output=Sha256Digests.sha256Hex(write.writeOutputBinding());var authorization=org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.authorizationSha256(approval.receipt());
            return new Selection(commitment,ReadTaskApproval.dependencyMaterialization(dependency.target,selected,task,intent,output,authorization,
                    dependency.request,observed,dependency.fields),ReadTaskWindow.Source.dependencyMaterialization(task,selected.snapshot().snapshotId(),dependency.request.digest(),
                    intent.refreshOperationSha256(),output,authorization,observed.pinRevision(),dependency.request.scope().minimumPublicationRevision()));
        }
        if(state.requireSelectedReadPlan() instanceof MetaNativeMaterializationInputEvidence evidence){
            if(!task.getSplitsList().equals(evidence.splits())
                    ||!Sha256Digests.sha256Hex(task.getSubstraitPlan().toByteArray()).equals(evidence.planSha256())
                    ||!evidence.session().equals(session.map(value->value.state().selection()))
                    ||grant.getObjectStoreReadBytes()<=Math.addExact(refresh.metadata().revision().sizeBytes(),
                            evidence.input().metadata().sizeBytes()))throw new SecurityException("Native private task did not retain its complete original roster");
            var definition=scheduled.map(run->run.requireOriginalFullPlan(intent))
                    .orElseGet(()->CoordinatorMetaSqlSessionAdmission.requireMaterializationFullPlan(session.orElseThrow(),intent));
            definition.require(intent,task);
            var commitment=state.journalAcceptanceSha256(event);
            var binding=scheduled.map(MetaScheduledMaterializationRun::binding)
                    .orElseGet(()->CoordinatorMetaSqlSessionAdmission.initialQueryEvent(session.orElseThrow()));
            var scoped=scheduled.map(MetaScheduledMaterializationRun::scopedRequestFingerprint)
                    .orElseGet(()->session.orElseThrow().scopedRequestFingerprint());
            requireInsertAcceptance(event,state.journalGrant(),binding,evidence.target(),scoped,commitment);
            String output=Sha256Digests.sha256Hex(write.writeOutputBinding());
            String authorization=org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.authorizationSha256(approval.receipt());
            return new Selection(commitment,ReadTaskApproval.materialization(evidence.target(),evidence.input(),task,
                    intent,output,authorization),ReadTaskWindow.Source.nativeFullMaterialization(task,evidence.input(),intent,output,authorization));
        }
        var evidence = MetaIcebergReadEvidence.require(state);
        if (grant.getSpillBytes() <= 0 || grant.getObjectStoreWriteBytes() <= 0
                || grant.getObjectStoreReadBytes() <= Math.addExact(refresh.metadata().revision().sizeBytes(),
                        evidence.input().metadata().sizeBytes())
                || !approval.receipt().equals(write.authorizationReceipt()) || approval.snapshotId() != -1
                || !refresh.prepared().tableUuid().toString().equals(approval.tableUuid())
                || !evidence.session().equals(session.map(value -> value.state().selection()))
                || !approval.maintenanceStatementAuthority().equals(scheduled.map(value ->
                        (org.pangrova.query.api.session.StatementAuthorityBinding) value))
                || evidence.quality().isPresent() || task.getSplitsCount() != 1
                || !task.getSplits(0).equals(evidence.split())
                || !Sha256Digests.sha256Hex(task.getSubstraitPlan().toByteArray()).equals(evidence.planSha256())) {
            throw new SecurityException("Changed materialization input or output");
        }
        var commitment = state.journalAcceptanceSha256(event);
        var binding = scheduled.map(MetaScheduledMaterializationRun::binding)
                .orElseGet(() -> CoordinatorMetaSqlSessionAdmission.initialQueryEvent(session.orElseThrow()));
        var scoped = scheduled.map(MetaScheduledMaterializationRun::scopedRequestFingerprint)
                .orElseGet(() -> session.orElseThrow().scopedRequestFingerprint());
        requireInsertAcceptance(event, state.journalGrant(), binding, evidence.target(), scoped, commitment);
        var output = Sha256Digests.sha256Hex(write.writeOutputBinding());
        String authorization = org.pangrova.coordinator.query.task.write.ManagedInsertAuthority
                .authorizationSha256(approval.receipt());
        return new Selection(commitment, ReadTaskApproval.materialization(evidence.target(), evidence.input(), task,
                intent, output, authorization), ReadTaskWindow.Source.materialization(evidence.split()));
    }

    private Selection ordinary(QueryStateMachine state, TaskRequest task, QueryStateEvent event) {
        if (catalogs == null || task.getSplitsCount() != 0 || task.hasCdcIngest()
                || task.hasWorkerLocalCopyInput() || task.getWorkerLocalStorageBindingsCount() != 0) {
            throw new SecurityException("Expected one admitted ordinary Lance INSERT");
        }
        var issued = LanceOrdinaryFileAuthority.Issued.require(writes.originalOrdinaryFile(task));
        var scope = MetaLanceOrdinarySlots.scope(catalogs, issued);
        var pending = writes.peekWriteState(event.queryId());
        var authority = writes.managedApproval(event.queryId(), pending);
        if (!authority.receipt().equals(issued.authority()) || authority.snapshotId() != issued.source().version()
                || !authority.tableUuid().equals(issued.source().tableId())) {
            throw new SecurityException("Changed original Lance write approval");
        }
        var commitment = state.journalAcceptanceSha256(event);
        if (authority instanceof MetaLanceInsert.Child child) {
            child.requireOriginal(event);
        } else {
            var admission = writes.requireAdmission(event.queryId(), pending);
            var binding = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
            requireInsertAcceptance(event, state.journalGrant(), binding, issued.inventory().tenantId(),
                    issued.principal(), admission.scopedRequestFingerprint(), commitment);
        }
        return new Selection(commitment, ReadTaskApproval.ordinaryFile(issued, scope),
                ReadTaskWindow.Source.ordinaryFile(issued, scope));
    }

    private Selection paimon(QueryStateMachine state, TaskRequest task, QueryStateEvent event) {
        var grant = task.getResourceGrant();
        if (grant.getSpillBytes() <= 0 || grant.getObjectStoreWriteBytes() <= 0) {
            throw new SecurityException("Paimon INSERT requires a bounded spool and storage grant");
        }
        var query = event.queryId();
        var pending = writes.peekWriteState(query);
        var selected = MetaPaimonInsert.accepted(writes, query, pending);
        var admission = selected.admission();
        var row = selected.parent();
        var binding = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
        var commitment = state.journalAcceptanceSha256(event);
        requireInsertAcceptance(event, state.journalGrant(), binding, row.tenant(), row.actor(),
                admission.scopedRequestFingerprint(), commitment);
        selected.allocation(task);
        var scope = org.pangrova.coordinator.query.task.write.ManagedInsertAuthority
                .authorizationSha256(selected.receipt());
        if (selected.paimonMutationActions().isPresent()) {
            var actions=selected.paimonMutationActions().orElseThrow();
            if (!actions.statementMode().equals(task.getExecutionOptions().getWrite().getWriteMode())
                    || !(state.requireSelectedReadPlan() instanceof MetaPaimonReadEvidence input)) {
                throw new SecurityException("Missing accepted fixed-PK DELETE source");
            }
            return new Selection(commitment,ReadTaskApproval.paimonDelete(row,task,
                    Sha256Digests.sha256Hex(pending.writeOutputBinding()),scope,input.currentDelete(selected,task),actions),
                    ReadTaskWindow.Source.paimonDelete(row,commitment,task,actions));
        }
        return new Selection(commitment, ReadTaskApproval.paimonInsert(row, task,
                Sha256Digests.sha256Hex(pending.writeOutputBinding()), scope), ReadTaskWindow.Source.paimonInsert());
    }

    static void requireInsertAcceptance(QueryStateEvent event, ExecutionAnchor grant,
            MetaQueryJournalPublisher.InitialQueryEvent binding, IcebergInputReader.Target target,
            String scopedFingerprint, String commitment) {
        requireInsertAcceptance(event, grant, binding, target.tenant(), target.principal(), scopedFingerprint,
                commitment);
    }

    private static void requireInsertAcceptance(QueryStateEvent event, ExecutionAnchor grant,
            MetaQueryJournalPublisher.InitialQueryEvent binding, String tenant, String principal,
            String scopedFingerprint, String commitment) {
        if (event.acceptance() == null || !event.acceptance().requestFingerprint().equals(scopedFingerprint)
                || !event.acceptance().principal().equals(principal)
                || !binding.subject().tenant().equals(tenant)
                || !binding.subject().principal().equals(principal)
                || !binding.owner().anchor().equals(grant) || !grant.executionId().equals(event.queryId())
                || !binding.eventId().equals(event.context().eventId())
                || binding.timestampMillis() != event.context().timestampMs()
                || !binding.acceptanceSha256().equals(commitment)) {
            throw new SecurityException("Managed INSERT differs from the accepted SQL session and execution owner");
        }
    }

    static Instant approvalExpiry(ExecutionAnchor original, ExecutionAnchor current, Instant limit) {
        var expires = Instant.ofEpochMilli(Math.min(current.expiresAt().toEpochMilli(), limit.toEpochMilli()));
        if (!MetaExecutionGrants.sameGrant(original, current) || !Instant.now().isBefore(expires)) {
            throw new IllegalStateException("Read execution ownership expired or changed");
        }
        return expires;
    }
}
