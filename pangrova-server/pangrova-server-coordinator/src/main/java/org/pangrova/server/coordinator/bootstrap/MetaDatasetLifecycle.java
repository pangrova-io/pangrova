package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetReleaseAction;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.CatalogExportRequest;
import org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority;
import org.pangrova.ai.control.feature.DatasetDerivedMediaOutput;
import org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration.AuthorityCheck;
import org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision;
import org.pangrova.ai.control.feature.DatasetRealtimeHistorySelector;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.codec.format.GenerationArtifactReportEvidence;
import org.pangrova.generation.codec.format.TabularExportManifestCodec;
import org.pangrova.metastore.client.GenerationClient;
import org.pangrova.metastore.client.TrainingDatasetClient;
import org.pangrova.metastore.client.TrainingDatasetClient.Observed;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.pangrova.server.coordinator.bootstrap.DatasetLedger.Phase;

/** Publication, read admission and reclamation share the original definition revision. */
final class MetaDatasetLifecycle extends MetaTrainingDatasets implements TrainingDatasetLifecycleStore {
    private final Supplier<MetaSourceObjects> physicalObjects;

    MetaDatasetLifecycle(Supplier<CoordinatorMetaRuntime> runtime) {
        this(runtime, () -> null);
    }

    MetaDatasetLifecycle(Supplier<CoordinatorMetaRuntime> runtime, Supplier<MetaSourceObjects> physicalObjects) {
        super(runtime, physicalObjects);
        this.physicalObjects = physicalObjects;
    }

    static void require(boolean condition) {
        if (!condition) throw new IllegalStateException("Training Dataset authority differs from the original");
    }

    record Edit(Operation call, Observed before, Document document, DatasetLedger ledger) {
        static Edit of(Operation call, Observed record) {
            return new Edit(call, record, Document.decode(record.row()), DatasetLedger.decode(record.row()));
        }

        Definition definition() { return Objects.requireNonNull(document.definition()); }
        Key key() { return definition().key(); }
        String tenant() { return key().id().tenantId(); }
        Version current() {
            var stored = version(before.row(), document);
            var old = ledger.published;
            if (old == null || definition().outputSchemaSha256().equals(old.schemaSha256())) return stored;
            // Earlier rows stored the file-format schema digest here. Never rewrite a foreign checksum by guesswork.
            var manifest = publication(this).manifest();
            require(old.equals(receipt(manifest, manifest.schemaSha256())));
            return new Version(stored.definition(),stored.state(),stored.pinState(),stored.intent(),stored.export(),
                    Optional.of(receipt(manifest, definition().outputSchemaSha256())),stored.snapshot());
        }
        void live(Intent intent, Instant now) {
            require(definition().retentionUntil().isAfter(now)
                    && current().pinState() == TrainingDatasetPinState.PINNED
                    && ledger.phase != Phase.RELEASING && ledger.phase != Phase.RETIRED);
            checkIntent(document, before.row(), intent);
        }

        Version commit() { return commit(Optional.empty()); }
        Version commit(Optional<GenerationClient.Submission> build) {
            return commit(build, ByteString.EMPTY);
        }

        Version commit(Optional<GenerationClient.Submission> build, ByteString drain) {
            var row = before.row().withControl(ledger.encode(before.row()));
            var result = version(row, document);
            if (!row.equals(before.row())) {
                call.client().apply(call.runtime().sourceActor(call.deadline()), Optional.of(before), row, build, drain,
                        call.deadline(), call.workflow());
            }
            return result;
        }
    }

    @Override public org.pangrova.ai.control.feature.DatasetPhysicalManifest.Store physicalManifests() {
        return new MetaDatasetPhysicalStore(this, physicalObjects, Optional.empty());
    }

    @Override public SnapshotQualificationReceipt recordSnapshotQualification(Key key, Intent intent, Instant now,
            java.util.function.Function<SnapshotPlanningReceipt,String> inspect) {
        return MetaPaimonDatasetQualification.record(this,key,intent,now,inspect);
    }

    @Override public <T>T inspectSnapshotPlanning(Key key, Intent intent, Instant now,
            java.util.function.Function<SnapshotPlanningReceipt,T> inspect) {
        return MetaPaimonDatasetQualification.inspect(this,key,intent,now,inspect);
    }

    private Edit edit(Key key) {
        var call = operation();
        return Edit.of(call, call.require(key));
    }

    @Override public Optional<Version> findExport(String tenant, String jobId) {
        var call = operation();
        return call.client().findJob(tenant, jobId, call.deadline(), call.workflow())
                .map(record -> Edit.of(call, record).current());
    }

    @Override public Version bindExport(Key key, CatalogExportRequest request, GenerationJob job,
            GenerationDispatchSpec dispatch, List<GenerationPage> pages, String storage, Instant now) {
        var edit = edit(key);
        var intent = new Intent(dispatch.principal(), dispatch.authorizationScope());
        // The caller cannot substitute a new protected input (or omit one) by changing both
        // the job and request digests. Bind to the original logical source vector and schema.
        var inputs = job.dependencySet().tabularInputs().orElseThrow(() ->
                new IllegalArgumentException("Dataset export needs its frozen source vector and output schema"));
        if (!inputs.snapshots().equals(edit.document().logical().sourceSnapshots())
                || !inputs.outputSchemaSha256().equals(edit.definition().outputSchemaSha256())) {
            throw new IllegalArgumentException("Dataset export differs from its frozen source vector or output schema");
        }
        requireExportPins(edit.document().holds(), edit.before().row().holds());
        edit.live(intent, now);
        var id = key.id();
        var source = edit.definition().source();
        require(edit.definition().strategy() == TrainingDatasetReadStrategy.MATERIALIZED
                && request.objectKind() == CatalogExportKind.TRAINING_DATASET
                && request.tenantId().equals(id.tenantId()) && request.catalogName().equals(id.catalogName())
                && request.schemaName().equals(id.schemaName()) && request.objectName().equals(id.datasetName())
                && request.objectVersion() == key.version() && request.requestedBy().equals(intent.principal())
                && job.tenantId().equals(request.tenantId()) && job.jobId().equals(request.jobId())
                && job.artifactId().equals(request.artifactId()) && job.stagingGeneration().equals(request.generation())
                && job.sourceId().equals(source.id()) && job.sourceSnapshot().equals(source.snapshot())
                && job.dependencySet().sha256().equals(request.dependencySha256()));
        var original = MetaGenerationJobs.submission(job, dispatch, pages);
        var binding = new Export(job.artifactId(), job.stagingGeneration(), job.jobId(), storage);
        var ledger = edit.ledger();
        if (ledger.export != null) {
            require(binding.equals(ledger.export) && ledger.pages.equals(pages.stream().map(GenerationPage::pageId).toList()));
            new MetaGenerationJobs(edit.call()::runtime).requireSubmitted(original);
            return edit.current();
        }
        require(ledger.phase == Phase.ACQUIRING);
        ledger.phase = Phase.EXPORTING;
        ledger.export = binding;
        ledger.pages = pages.stream().map(GenerationPage::pageId).toList();
        return edit.commit(Optional.of(original));
    }

    /** Replays must match every original owner too, even when a different input is primary. */
    static void requireExportPins(List<DatasetSourceHold> members, List<TrainingDatasetClient.Hold> originals) {
        if (members.isEmpty() || members.size() != originals.size()) {
            throw new IllegalStateException("Dataset export requires its complete original source vector");
        }
        for (int i = 0; i < members.size(); i++) {
            var original = originals.get(i);
            var member = members.get(i);
            // Edit.of already verified every immutable digest against this exact ordered document.
            if (original.phase() != TrainingDatasetClient.Phase.PINNED || !original.source().equals(member.source().id())
                    || coLocated(original) != requiresLocalExport(member)) {
                throw new IllegalStateException("Dataset export requires every original source pin");
            }
        }
    }

    private static void verifySnapshot(Edit edit, SnapshotPublication publication, Intent intent, Instant now) {
        if (edit.current().pinState() != TrainingDatasetPinState.PINNED) {
            throw new IllegalStateException("Missing exact retained logical source");
        }
        edit.live(intent, now);
        var members = edit.document().holds();
        var logical = edit.document().logical();
        String subject = DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope());
        String identity = members.get(0).readIdentity();
        String manifest = edit.definition().publicSnapshotVector()
                ? TrainingDatasetLifecycleStore.publishedVectorManifest(edit.definition(), logical, intent, subject, members)
                : TrainingDatasetLifecycleStore.snapshotManifestSha256(edit.definition(), logical,
                        intent.principal(), subject, identity);
        if (!identity.equals(publication.sourceReadIdentity()) || !manifest.equals(publication.manifestSha256())
                || publication.publishedAt().isAfter(now)) {
            throw new IllegalStateException("Snapshot differs from the exact persisted definition");
        }
    }

    private static Version publishSnapshot(Edit edit, SnapshotPublication publication) {
        var ledger = edit.ledger();
        if (ledger.snapshot != null) {
            require(ledger.snapshot.manifestSha256().equals(publication.manifestSha256()));
            return edit.current();
        }
        require(ledger.phase == Phase.ACQUIRING);
        ledger.snapshot = publication;
        ledger.phase = Phase.SNAPSHOT;
        return edit.commit();
    }

    @Override public Version markSnapshotPublished(Key key, SnapshotPublication publication, Intent intent, Instant now) {
        var edit = edit(key);
        verifySnapshot(edit, publication, intent, now);
        if (definition(edit).has("external_media")) {
            throw new IllegalStateException("Missing declared external-media proof root");
        }
        return publishSnapshot(edit, publication);
    }

    private record Publication(GenerationManifest manifest, TabularExportManifestCodec.VerifiedLayout layout,
            Map<String, GenerationArtifactReportEvidence.VerifiedReport> reports) {
        List<GenerationOutput> outputs() {
            return layout.outputs();
        }

        TabularExportManifestCodec.VerifiedLayout requireManifest(GenerationManifest expected) {
            require(manifest.equals(expected));
            return layout;
        }
    }

    private static MetaGenerationJobs builds(Edit edit) {
        return new MetaGenerationJobs(edit.call()::runtime);
    }

    private static Publication publication(Edit edit) {
        var export = Objects.requireNonNull(edit.ledger().export);
        var jobs = builds(edit);
        var accepted = jobs.published(edit.tenant(), export.jobId()).orElseThrow(
                () -> new IllegalStateException("Missing original Training Dataset publication"));
        var manifest = accepted.manifest();
        require(manifest.tenantId().equals(edit.tenant()) && manifest.jobId().equals(export.jobId())
                && manifest.artifactId().equals(export.artifactId()) && manifest.generation().equals(export.generation())
                && manifest.sourceSnapshot().equals(edit.definition().source().snapshot())
                && manifest.sourceId().equals(edit.definition().source().id())
                && manifest.dependencySet().tabularInputs().orElseThrow().outputSchemaSha256()
                        .equals(edit.definition().outputSchemaSha256()));
        var outputs = List.copyOf(accepted.outputs());
        require(outputs.size() == manifest.objectCount()
                && outputs.stream().mapToLong(GenerationOutput::rowCount).reduce(0L, Math::addExact) == manifest.rowCount()
                && outputs.stream().mapToLong(GenerationOutput::sizeBytes).reduce(0L, Math::addExact) == manifest.totalBytes()
                && outputs.stream().map(GenerationOutput::objectId).distinct().count() == outputs.size());
        var original = jobs.original(edit.tenant(), export.jobId()).orElseThrow();
        var verified = verifiedPages(edit, original, accepted.reports(), true);
        var receipts = verified.values().stream().flatMap(page -> page.outputs().stream()).toList();
        var layout = TabularExportManifestCodec.verifyLayout(manifest, outputs);
        require(TabularExportManifestCodec.verifyAndOrder(manifest, receipts).equals(layout.outputs()));
        return new Publication(manifest, layout, verified);
    }

    private static Published receipt(GenerationManifest manifest, String logicalSchema) {
        return new Published(manifest.manifestSha256(), logicalSchema, manifest.rowCount(),
                manifest.objectCount(), manifest.totalBytes(), manifest.publishedAt());
    }

    /** A failed/timed-out verifier cannot publish. Another enrolled poller may resume the same immutable
     * manifest after a confirmed Meta clock cut passes the claim. Verification has no external writes. */
    @Override public Version markPublished(Key key, GenerationManifest manifest, Intent intent,
            Consumer<GenerationOutput> requireOutput, Instant now) {
        var call = operation();
        var actor = call.runtime().sourceActor(call.deadline());
        var ticket = UUID.randomUUID();
        boolean verified = false;
        for (int retry = 0;; retry++) {
            var cut = call.client().findAt(wireKey(key), call.deadline(), call.workflow()).orElseThrow();
            var edit = Edit.of(call, cut.value());
            edit.live(intent, now);
            require(edit.definition().retentionUntil().isAfter(cut.observedAt()));
            var ledger = edit.ledger();
            var receipt = receipt(manifest, edit.definition().outputSchemaSha256());
            String identity = org.pangrova.common.crypto.Sha256Digests.sha256Hex(Document.bytes(manifest).toByteArray());
            if (ledger.published != null) {
                if (ledger.publicationIdentity == null) publication(edit).requireManifest(manifest);
                else require(ledger.publicationIdentity.equals(identity));
                var version = edit.current();
                require(version.published().filter(receipt::equals).isPresent());
                return version;
            }
            require(ledger.phase == Phase.EXPORTING && ledger.export != null
                    && ledger.export.jobId().equals(manifest.jobId()) && ledger.export.artifactId().equals(manifest.artifactId())
                    && ledger.export.generation().equals(manifest.generation()) && edit.tenant().equals(manifest.tenantId()));
            var claim = ledger.publicationCheck;
            boolean mine = claim != null && claim.nonce().equals(ticket)
                    && claim.coordinator().equals(actor.coordinatorId()) && claim.incarnation().equals(actor.coordinatorIncarnation())
                    && claim.enrollment()==actor.enrollmentRevision();
            if (claim != null && !claim.manifest().equals(manifest.manifestSha256())) {
                throw new IllegalStateException("Another original holds this Dataset publication");
            }
            if (verified && (!mine || !claim.until().isAfter(cut.observedAt()))) {
                throw new IllegalStateException("Dataset output verification lost its claim");
            }
            if (!mine) {
                if (claim != null && claim.until().isAfter(cut.observedAt())) {
                    awaitVerifier(call, retry);
                    continue;
                }
                // Bind the claim to the accepted Native manifest, not just caller-supplied identifiers.
                var accepted = publication(edit); accepted.requireManifest(manifest);
                Instant until = cut.observedAt().plusSeconds(30);
                if (until.isAfter(edit.definition().retentionUntil())) until=edit.definition().retentionUntil();
                ledger.publicationCheck = new DatasetLedger.PublicationCheck(manifest.manifestSha256(), actor.coordinatorId(),
                        actor.coordinatorIncarnation(),actor.enrollmentRevision(),ticket,until);
                try { edit.commit(); } catch (TrainingDatasetClient.Conflict conflict) { continue; }
                try {
                    accepted.outputs().forEach(requireOutput);
                    verified = true;
                } catch (RuntimeException | Error failure) {
                    releaseVerification(key,ticket,failure);
                    throw failure;
                }
                continue;
            }
            require(verified);
            ledger.published = receipt;
            ledger.publicationIdentity=identity;
            ledger.publicationCheck = null;
            ledger.phase = Phase.MATERIALIZED;
            try { return edit.commit(); } catch (TrainingDatasetClient.Conflict conflict) { /* inspect next committed cut */ }
        }
    }

    private static void awaitVerifier(Operation call, int retry) {
        long nanos = Math.min(call.workflow().remainingNanos(), java.util.concurrent.TimeUnit.MILLISECONDS
                .toNanos(Math.min(200L, 10L << Math.min(retry, 4))));
        java.util.concurrent.locks.LockSupport.parkNanos(nanos);
        if (Thread.currentThread().isInterrupted()) throw new IllegalStateException("Dataset publication interrupted");
    }

    private void releaseVerification(Key key, UUID ticket, Throwable failure) {
        try {
            var edit = edit(key);
            if (edit.ledger().publicationCheck != null && edit.ledger().publicationCheck.nonce().equals(ticket)) {
                edit.ledger().publicationCheck=null;
                edit.commit();
            }
        } catch (RuntimeException cleanup) {failure.addSuppressed(cleanup);}
    }

    @Override public IndexedPage indexedPage(Key key, GenerationManifest manifest, Intent intent, long start, long stop,
            long maxBytes, int maxObjects, Instant now) {
        var edit = edit(key);
        edit.live(intent, now);
        require(edit.ledger().phase == Phase.MATERIALIZED && start >= 0 && start < stop && stop <= manifest.rowCount()
                && maxObjects > 0 && maxObjects <= MAX_INDEX_PAGE_OBJECTS && maxBytes > 0
                && edit.ledger().published.manifestSha256().equals(manifest.manifestSha256()));
        var originals = publication(edit).requireManifest(manifest);
        var planned = originals.nonemptyRanges(start, stop, maxBytes, maxObjects);
        var selected = planned.page();
        var ranges = planned.ranges().stream()
                .map(item -> new IndexedRange(item.output(), item.start(), item.stop())).toList();
        require(selected.objectCount() == ranges.size());
        return new IndexedPage(selected.stop(), selected.fullObjectBytes(), ranges);
    }

    private static Map<String, GenerationArtifactReportEvidence.VerifiedReport> verifiedPages(Edit edit,
            MetaGenerationJobs.Original original,
            List<org.pangrova.generation.api.page.GenerationPageCompletion> accepted, boolean published) {
        var ledger = edit.ledger();
        var winners = accepted.stream().collect(java.util.stream.Collectors.toMap(
                org.pangrova.generation.api.page.GenerationPageCompletion::pageId, java.util.function.Function.identity()));
        require(original.pages().stream().map(GenerationPage::pageId).toList().equals(ledger.pages));
        var reports = new java.util.LinkedHashMap<String, GenerationArtifactReportEvidence.VerifiedReport>();
        for (var page : original.pages()) {
            if (!published && !winners.containsKey(page.pageId())) {
                require(!ledger.winners.containsKey(page.pageId()));
                continue;
            }
            var receipt = Objects.requireNonNull(winners.remove(page.pageId()), "Missing Training Dataset winner");
            require(receipt.tenantId().equals(edit.tenant()) && receipt.jobId().equals(ledger.export.jobId()));
            var winner = DatasetLedger.Winner.from(receipt);
            var observed = ledger.winners.get(page.pageId());
            if (observed != null) require(observed.equals(winner));
            if (!original.dispatch().stageGraph().requireStage(page.stageId()).publicationOutput()) {
                require(receipt.outputs().isEmpty());
                continue;
            }
            var proof = winner.verify(edit.definition(), ledger.export, page, receipt);
            require(proof.tabularOutputSchemaSha256().equals(edit.definition().outputSchemaSha256()));
            reports.put(page.pageId(), proof);
        }
        require(winners.isEmpty() && (!published || !reports.isEmpty()));
        return reports;
    }

    @Override public PublishedArrowSchema emptyResultSchema(Key key, GenerationManifest manifest,
            Intent intent, Instant now) {
        var edit = edit(key);
        edit.live(intent, now);
        require(edit.ledger().phase == Phase.MATERIALIZED && manifest.rowCount() == 0
                && edit.ledger().published.manifestSha256().equals(manifest.manifestSha256()));
        var publication = publication(edit);
        publication.requireManifest(manifest);
        var first = publication.reports().values().iterator().next();
        require(first.outputs().size() == 1 && first.outputs().get(0).rowCount() == 0);
        var schema = first.wireSchema().orElseThrow();
        schema.requireSource(true, edit.definition().columns());
        var types = manifest.dependencySet().tabularInputs().orElseThrow().logicalTypesSha256();
        require(types.orElse("").equals(first.tabularOutputLogicalTypesSha256()));
        var logical = edit.document().logical();
        schema.requireLogicalTypes(types.isEmpty() ? List.of()
                : org.pangrova.ai.control.feature.DatasetTabularLogicalSchema.require(
                        edit.definition(), logical.schemaJson(), logical.sourceSnapshots(), manifest.dependencySet()));
        return new PublishedArrowSchema("ARROW_IPC_SCHEMA_STREAM_V1", schema.ipcBase64(), schema.sha256(),
                edit.definition().outputSchemaSha256());
    }

    @Override public Version markFailed(Key key, String jobId, Instant now) {
        var edit = edit(key);
        require(edit.ledger().export.jobId().equals(jobId));
        var state = builds(edit).findJob(edit.tenant(), jobId).orElseThrow().state();
        require(state == GenerationJobState.CANCELLED || state == GenerationJobState.FAILED);
        if (edit.ledger().phase == Phase.FAILED) return edit.current();
        require(edit.ledger().phase == Phase.EXPORTING);
        edit.ledger().phase = Phase.FAILED;
        return edit.commit();
    }

    private Optional<Edit> byRead(String id) {
        var call = operation();
        return call.client().findRead(id, call.deadline(), call.workflow()).map(row -> Edit.of(call, row));
    }

    private static ReadLease original(Edit edit, ReadRequest request) {
        var read = edit.ledger().reads.get(request.readId()).lease();
        require(read.request().equals(request));
        return read;
    }

    private static ReadLease move(Edit edit, ReadLease lease, TrainingDatasetReadState state) {
        return move(edit, lease, state, ByteString.EMPTY);
    }

    private static ReadLease move(Edit edit, ReadLease lease, TrainingDatasetReadState state, ByteString drain) {
        var previous = edit.ledger().reads.get(lease.request().readId());
        return move(edit, lease, state, drain, previous == null ? null : previous.purpose());
    }

    private static ReadLease move(Edit edit, ReadLease lease, TrainingDatasetReadState state, ByteString drain,
            String purpose) {
        var request = lease.request();
        var next = new ReadLease(request, lease.generation(), state);
        edit.ledger().reads.put(request.readId(), DatasetLedger.Admission.from(next, purpose));
        edit.commit(Optional.empty(), drain);
        return next;
    }

    @Override public ReadLease prepareRead(ReadRequest request, Intent intent, Instant now) {
        require(request.derivedReadBinding().isEmpty());
        return prepare(edit(request.key()), request, intent, now, false);
    }

    @Override public ReadLease prepareMaterializedQualificationRead(ReadRequest request, Intent intent, Instant now) {
        return prepare(edit(request.key()), request, intent, now, true);
    }

    @Override public void requireDerivedSnapshotAncestryQualification(ReadRequest request, Intent intent,
            UserIdentity subject, DatasetDerivedMediaAuthority expected, Instant now) {
        var edit = edit(request.key());
        edit.live(intent, now);
        DatasetDerivedSources.qualify(edit, request, subject, expected, now);
    }

    @Override public ReadLease prepareDerivedSnapshotRead(ReadRequest request, Intent intent, UserIdentity subject,
            DatasetDerivedMediaAuthority expected, Instant now) {
        var edit = edit(request.key());
        DatasetDerivedSources.qualify(edit, request, subject, expected, now);
        return prepare(edit, request, intent, now, false);
    }

    private ReadLease prepare(Edit edit, ReadRequest request, Intent intent, Instant now, boolean qualification) {
        if (edit.current().state() != TrainingDatasetState.PUBLISHED) {
            throw new IllegalStateException("Training Dataset requires a live published range");
        }
        edit.live(intent, now);
        var definition = edit.definition();
        var version = edit.current();
        DatasetDerivedSources.requireAuthority(edit, edit.before().lineageAvailable());
        require(request.principal().equals(intent.principal())
                && !definition.privateSingletonQualification() && request.expiresAt().isAfter(now)
                && !request.expiresAt().isAfter(definition.retentionUntil())
                && definition.strategy() == request.strategy() && DatasetDerivedSources.bound(edit, request)
                && version.readManifestSha256().filter(request.manifestSha256()::equals).isPresent());
        if (request.strategy() == TrainingDatasetReadStrategy.SNAPSHOT) {
            require(!qualification && request.columns().equals(definition.columns()) && version.snapshot().isPresent());
        } else {
            int count = edit.document().holds().size();
            boolean typed = !definition.publicSourceVector()
                    && org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification
                            .inventory(edit.document().logical()).isPresent();
            boolean privateOnly = definition.privateMaterializedVector(count) || typed;
            require(qualification == privateOnly && definition.columns().containsAll(request.columns())
                    && request.stop() <= version.published().orElseThrow().rowCount()
                    && (!definition.publicSourceVector() || definition.publicMaterializedVector(count))
                    && (!typed || count != 1 || definition.source().location().startsWith("s3://")));
        }
        var next = new ReadLease(request, version.export().map(Export::generation).orElse(null),
                TrainingDatasetReadState.PREPARING);
        if (edit.ledger().reads.containsKey(request.readId())) {
            var existing = byRead(request.readId()).orElseThrow();
            var admitted = existing.ledger().reads.get(request.readId());
            require(existing.before().readAuthorized() && original(existing, request).equals(next)
                    && (admitted.purpose() == null || qualification && DatasetLedger.Admission.PRIVATE.equals(admitted.purpose())));
            return next;
        }
        return move(edit, next, TrainingDatasetReadState.PREPARING, ByteString.EMPTY,
                qualification ? DatasetLedger.Admission.PRIVATE : null);
    }

    @Override public Optional<ReadLease> findReadByExecution(String id) {
        return byRead(id).map(edit -> edit.ledger().reads.get(id).lease());
    }

    @Override public Optional<ReadLease> findRead(String tenant, String id) {
        return findReadByExecution(id).filter(lease -> tenant.equals(lease.request().key().id().tenantId()));
    }

    @Override public Map<ReadIdentity, ReadLease> findReads(List<ReadIdentity> identities) {
        require(identities.size() <= MAX_READ_LOOKUPS);
        var result = new HashMap<ReadIdentity, ReadLease>();
        for (var id : Set.copyOf(identities)) {
            findRead(id.tenantId(), id.readId()).ifPresent(lease -> result.put(id, lease));
        }
        return Map.copyOf(result);
    }

    @Override public ReadLease requireCurrentSnapshotRead(ReadRequest request, Instant now) {
        var edit = byRead(request.readId()).orElseThrow();
        var lease = original(edit, request);
        DatasetDerivedSources.requireAuthority(edit, edit.before().readAuthorized());
        require(request.strategy() == TrainingDatasetReadStrategy.SNAPSHOT && request.expiresAt().isAfter(now)
                && edit.before().readAuthorized() && DatasetDerivedSources.bound(edit, request)
                && (lease.state() == TrainingDatasetReadState.PREPARING
                || lease.state() == TrainingDatasetReadState.ACTIVE));
        return lease;
    }

    @Override public boolean activateRead(ReadRequest request, Instant now) {
        var record = byRead(request.readId());
        if (record.isEmpty()) return false;
        var edit = record.orElseThrow();
        var lease = original(edit, request);
        if (lease.state() != TrainingDatasetReadState.PREPARING && lease.state() != TrainingDatasetReadState.ACTIVE) {
            return false;
        }
        if (!edit.before().readAuthorized()) {
            // Classify a stale grant only. A new owner observation cannot reopen this lease.
            var call = edit.call();
            var owner = call.runtime().currentReadOwner(request.readId(), call.deadline(), call.workflow());
            if (!request.ownerId().equals(owner.ownerId())
                    || !request.ownerIncarnation().equals(owner.ownerIncarnation())
                    || request.ownerFence() != owner.fencingToken()) {
                throw new org.pangrova.query.api.exception.ExecutionOwnerLostException(
                        org.pangrova.query.api.enums.ExecutionOwnerLossReason.REPLACED);
            }
            DatasetDerivedSources.requireAuthority(edit, false);
            return false;
        }
        if (!DatasetDerivedSources.bound(edit, request) || !request.expiresAt().isAfter(now)) return false;
        if (lease.state() == TrainingDatasetReadState.ACTIVE) return true;
        move(edit, lease, TrainingDatasetReadState.ACTIVE);
        return true;
    }

    private static ReadLease close(Edit edit, ReadLease lease) {
        return switch (lease.state()) {
            case PREPARING, ACTIVE -> move(edit, lease, TrainingDatasetReadState.CLOSING);
            case CLOSING, DRAINED -> lease;
        };
    }

    @Override public Optional<ReadLease> requestClose(String tenant, String id, String principal, Instant now) {
        return byRead(id).filter(edit -> tenant.equals(edit.tenant()))
                .filter(edit -> principal.equals(edit.ledger().reads.get(id).principal()))
                .map(edit -> close(edit, edit.ledger().reads.get(id).lease()));
    }

    @Override public Optional<ReadLease> requestCloseIfAuthorizationRevoked(ReadRequest request, Instant now) {
        return byRead(request.readId()).filter(edit -> !edit.before().readAuthorized()
                || !DatasetDerivedSources.bound(edit, request)
                || !request.expiresAt().isAfter(now)).map(edit -> close(edit, original(edit, request)));
    }

    @Override public boolean reconcileSnapshotRead(ReadRequest request, Instant now) {
        require(request.strategy() == TrainingDatasetReadStrategy.SNAPSHOT);
        return retireRead(request, ByteString.EMPTY);
    }

    @Override public boolean recordDrained(ReadRequest request, byte[] drainEvidence, Instant now) {
        if (request.strategy() == TrainingDatasetReadStrategy.SNAPSHOT) {
            throw new IllegalStateException("Snapshot drain requires whole-query retirement");
        }
        require(drainEvidence.length > 0 && drainEvidence.length <= 4096);
        return retireRead(request, ByteString.copyFrom(drainEvidence));
    }

    private boolean retireRead(ReadRequest request, ByteString drain) {
        var record = byRead(request.readId());
        if (record.isEmpty()) return false;
        var edit = record.orElseThrow();
        var lease = original(edit, request);
        if (lease.state() == TrainingDatasetReadState.DRAINED) return true;
        if (drain.isEmpty() && !edit.before().retired()) return false;
        if (lease.state() != TrainingDatasetReadState.CLOSING) {
            close(edit, lease);
            edit = byRead(request.readId()).orElseThrow();
            lease = original(edit, request);
        }
        move(edit, lease, TrainingDatasetReadState.DRAINED, drain);
        return true;
    }

    private List<Edit> observations() {
        var call = operation();
        var result = new ArrayList<Edit>();
        Optional<TrainingDatasetClient.Key> cursor = Optional.empty();
        while (true) {
            var record = call.client().next(cursor, call.deadline(), call.workflow());
            if (record.isEmpty()) return result;
            var value = record.orElseThrow();
            if (!value.row().holds().isEmpty()) result.add(Edit.of(call, value));
            cursor = Optional.of(value.row().key());
        }
    }

    private List<ReadLease> leases() {
        return observations().stream().flatMap(edit -> edit.ledger().reads.values().stream())
                .map(DatasetLedger.Admission::lease).toList();
    }

    @Override public int reconcileRetiredSnapshotReads(int limit, Instant now) {
        require(limit > 0);
        int count = 0;
        for (var lease : leases()) {
            if (lease.request().strategy() == TrainingDatasetReadStrategy.SNAPSHOT
                    && lease.state() != TrainingDatasetReadState.DRAINED
                    && reconcileSnapshotRead(lease.request(), now) && ++count == limit) break;
        }
        return count;
    }

    @Override public List<ReadIdentity> requestExpiredDataReads(int limit, Instant now) {
        require(limit > 0);
        var result = new ArrayList<ReadIdentity>();
        for (var lease : leases()) {
            var request = lease.request();
            if (!request.expiresAt().isAfter(now) && lease.state() != TrainingDatasetReadState.DRAINED
                    && lease.state() != TrainingDatasetReadState.CLOSING) {
                var id = ReadIdentity.of(request);
                var observed = requestClose(id.tenantId(), id.readId(), request.principal(), now);
                if (observed.isPresent() && observed.orElseThrow().state() == TrainingDatasetReadState.CLOSING) {
                    result.add(id);
                    if (result.size() == limit) break;
                }
            }
        }
        return List.copyOf(result);
    }

    @Override public ClosingReadPage closingDataReads(Optional<ClosingReadCursor> after, int limit) {
        require(limit > 0 && limit <= MAX_READ_LOOKUPS);
        var order = java.util.Comparator.comparing(ReadIdentity::tenantId, Utf8Order::compareUnsigned)
                .thenComparing(ReadIdentity::readId, Utf8Order::compareUnsigned);
        var values = leases().stream().filter(lease -> lease.state() == TrainingDatasetReadState.CLOSING)
                .map(lease -> ReadIdentity.of(lease.request())).filter(id -> after.isEmpty()
                || order.compare(after.orElseThrow().after(), id) < 0
                && order.compare(id, after.orElseThrow().through()) <= 0).sorted(order).toList();
        if (values.size() <= limit) return new ClosingReadPage(values, Optional.empty());
        var through = after.map(ClosingReadCursor::through).orElseGet(() -> values.get(values.size() - 1));
        return new ClosingReadPage(values.subList(0, limit),
                Optional.of(new ClosingReadCursor(values.get(limit - 1), through)));
    }

    @Override public List<Key> publicationCandidates(int limit, Instant now) {
        require(limit > 0);
        return observations().stream().filter(e -> e.ledger().phase == Phase.EXPORTING
                && e.definition().retentionUntil().isAfter(now)
                && (e.ledger().publicationAfter == null || !e.ledger().publicationAfter.isAfter(now)))
                .limit(limit).map(Edit::key).toList();
    }

    @Override public void deferPublication(Key key, Instant after) {
        var edit = edit(key);
        if (edit.ledger().phase == Phase.EXPORTING) {
            edit.ledger().publicationAfter = Objects.requireNonNull(after);
            edit.commit();
        }
    }

    @Override public List<Key> retentionCandidates(int limit, Instant now) {
        require(limit > 0);
        return observations().stream().filter(e -> e.ledger().phase != Phase.RETIRED
                && !e.definition().retentionUntil().isAfter(now)
                && (e.ledger().retentionAfter == null || !e.ledger().retentionAfter.isAfter(now)))
                .limit(limit).map(Edit::key).toList();
    }

    @Override public void deferRetention(Key key, Instant after) {
        var edit = edit(key);
        if (edit.ledger().phase == Phase.RELEASING) {
            edit.ledger().retentionAfter = Objects.requireNonNull(after);
            edit.commit();
        }
    }

    @Override public Version retire(Key key, Instant now) {
        var edit = edit(key);
        if (edit.ledger().phase == Phase.RETIRED || edit.ledger().phase == Phase.RELEASING) return edit.current();
        edit.ledger().phase = Phase.RELEASING;
        return edit.commit();
    }

    private boolean drained(Edit edit) {
        var ledger = edit.ledger();
        if (ledger.phase != Phase.RELEASING || ledger.reads.values().stream()
                .anyMatch(lease -> lease.state() != TrainingDatasetReadState.DRAINED)) return false;
        if (ledger.export == null) return true;
        if (edit.before().cancelledReceiptCount().isPresent() || edit.before().failedReceiptCount().isPresent()) return ledger.published==null;
        if (!edit.before().publishedExportDrained()) return false;
        var accepted = builds(edit).published(edit.tenant(), ledger.export.jobId());
        if (accepted.isPresent()) {
            var manifest = accepted.orElseThrow().manifest();
            return manifest.tenantId().equals(edit.tenant()) && manifest.jobId().equals(ledger.export.jobId())
                    && manifest.generation().equals(ledger.export.generation())
                    && manifest.artifactId().equals(ledger.export.artifactId())
                    && (ledger.published == null || ledger.published.manifestSha256().equals(manifest.manifestSha256()));
        }
        // Cancellation alone cannot retire a Worker with an unresolved issued page.
        return false;
    }

    private static void requireHistoryMember(Document document, DatasetSourceHold hold) {
        require(document.holds().equals(List.of(hold)) && document.definition().pinOwner().equals(hold.owner())
                && document.definition().strategy() == TrainingDatasetReadStrategy.SNAPSHOT);
        DatasetRealtimeHistorySelector.fromDefinition(document.logical()).orElseThrow().requireHold(hold);
    }

    @Override public Version confirmHistoryHold(Key key, Intent intent, DatasetSourceHold hold, Instant now) {
        var edit = edit(key);
        var row = edit.before().row();
        require(row.control().stage() == 0 && row.expires().isAfter(now));
        requireHistoryMember(edit.document(), hold);
        checkIntent(edit.document(), row, intent);
        var selected = row.holds().get(0);
        if (selected.phase() == TrainingDatasetClient.Phase.PINNED) return edit.current();
        require(selected.phase() == TrainingDatasetClient.Phase.INTENDED);
        var pinned = transition(row, 0, TrainingDatasetClient.Phase.PINNED);
        edit.call().apply(Optional.of(edit.before()), pinned);
        return version(pinned, edit.document());
    }

    @Override public void requireHistoryHold(Version expected, DatasetSourceHold hold, Instant now) {
        var call = operation();
        var result = call.client().findPhysical(wireKey(expected.definition().key()), call.deadline(), call.workflow())
                .orElseThrow(() -> new SecurityException("Missing retained event history"));
        var row = result.row();
        if (!result.physicalReadAuthorized() || !row.expires().isAfter(now)
                || expected.state() != TrainingDatasetState.PUBLISHED || expected.pinState() != TrainingDatasetPinState.PINNED) {
            throw new SecurityException("Retained event history source access denied");
        }
        var document = Document.decode(row);
        requireHistoryMember(document, hold);
        require(expected.equals(version(row, document)));
    }

    @Override public List<SourceReleaseClaim> claimSourceReleases(Key key, Instant now) {
        var edit = edit(key);
        if (edit.definition().retentionUntil().isAfter(now) || !drained(edit)) return List.of();
        var ledger = edit.ledger();
        boolean changed = ledger.claims.isEmpty() || ledger.export != null && !Boolean.TRUE.equals(ledger.exportReleaseClaimed);
        if (changed) {
            if(ledger.export!=null)ledger.exportReleaseClaimed=true;
            for (var member : sourceHolds(edit.before().row())) {
                if (member.state() != TrainingDatasetPinState.ABSENT) {
                    var action = member.state() == TrainingDatasetPinState.PINNED
                            ? TrainingDatasetReleaseAction.UNPIN_CONFIRMED
                            : TrainingDatasetReleaseAction.REVOKE_UNCERTAIN;
                    ledger.claims.putIfAbsent(member.hold().owner(),
                            new SourceReleaseClaim(key, member.hold(), UUID.randomUUID(), action, now));
                }
            }
            if (DatasetRealtimeHistorySelector.fromDefinition(edit.document().logical()).isPresent()) {
                var hold = edit.document().holds().get(0);
                requireHistoryMember(edit.document(), hold);
                require(ledger.export == null && ledger.released.isEmpty());
                if (!edit.before().row().intent().isEmpty()) {
                    require(ledger.claims.size() == 1 && ledger.claims.get(hold.owner()).hold().equals(hold));
                    ledger.released.add(hold.owner());
                }
                ledger.phase = Phase.RETIRED;
                edit.commit();
                return List.of();
            }
        }
        // Repeat this check on recovery too. No co-located claim may escape to a connector.
        changed |= completeLocalClaims(key, edit.before().row().holds(), edit.document().holds(), ledger);
        if (changed) edit.commit();
        return ledger.claims.values().stream().filter(c -> !ledger.released.contains(c.hold().owner())).toList();
    }

    /** The original index remains held until the final Stage 6 transaction. */
    static boolean completeLocalClaims(Key key, List<TrainingDatasetClient.Hold> originals,
            List<DatasetSourceHold> members, DatasetLedger ledger) {
        require(ledger.phase == Phase.RELEASING && originals.size() == members.size());
        boolean changed = false;
        for (int index = 0; index < originals.size(); index++) {
            var original = originals.get(index);
            var member = members.get(index);
            // A committed RELEASING row forbids a later INTENDED -> ENTERED transition.
            // Only that transition issues the permit for an external pin. The original
            // ENTERED state must still be revoked by its owner, even when no ACK arrived.
            boolean neverIssued = original.phase() == TrainingDatasetClient.Phase.INTENDED
                    && original.lance().isPresent() && member.source().location().startsWith("s3://");
            if (!coLocated(original) && !neverIssued) continue;
            var action = neverIssued ? TrainingDatasetReleaseAction.REVOKE_UNCERTAIN
                    : TrainingDatasetReleaseAction.UNPIN_CONFIRMED;
            var claim = ledger.claims.get(member.owner());
            require(original.at(TrainingDatasetClient.Phase.ABSENT).equals(Document.originalHold(member))
                    && claim != null && claim.key().equals(key) && claim.hold().equals(member)
                    && claim.action() == action);
            changed |= ledger.released.add(member.owner());
        }
        return changed;
    }

    @Override public Version acknowledgeSourceRelease(SourceReleaseClaim claim, Instant now) {
        var edit = edit(claim.key());
        String owner = claim.hold().owner();
        require(claim.equals(edit.ledger().claims.get(owner)));
        if (edit.ledger().released.contains(owner)) return edit.current();
        require(drained(edit));
        edit.ledger().released.add(owner);
        if (edit.ledger().export == null && released(edit)) edit.ledger().phase = Phase.RETIRED;
        return edit.commit();
    }

    private boolean released(Edit edit) {
        if (!drained(edit)) return false;
        if (edit.before().row().intent().isEmpty()) return true;
        var ledger = edit.ledger();
        return ledger.released.equals(ledger.claims.keySet())
                && edit.document().holds().stream().allMatch(member -> ledger.released.contains(member.owner()));
    }

    /** Slot order is the accepted manifest or the sealed original page and receipt order. */
    private static List<ArtifactReclaim> artifacts(Edit edit, Optional<GenerationManifest> expected) {
        var ledger = edit.ledger();
        var export = ledger.export;
        Map<String, GenerationArtifactReportEvidence.VerifiedReport> reports;
        List<GenerationOutput> outputs;
        boolean failed=edit.before().failedReceiptCount().isPresent();
        if (edit.before().cancelledReceiptCount().isPresent() || failed) {
            require(ledger.published == null && expected.isEmpty());
            var jobs = builds(edit);
            var original = jobs.original(edit.tenant(), export.jobId()).orElseThrow();
            require(original.job().artifactId().equals(export.artifactId())
                    && original.job().stagingGeneration().equals(export.generation())
                    && original.job().sourceId().equals(edit.definition().source().id())
                    && original.job().sourceSnapshot().equals(edit.definition().source().snapshot()));
            var accepted = failed ? jobs.failedReceipts(edit.tenant(),export.jobId())
                    : jobs.cancelledReceipts(edit.tenant(), export.jobId(),edit.before().cancelledReceiptCount().orElseThrow());
            if(failed)require(accepted.size()==edit.before().failedReceiptCount().orElseThrow());
            reports = verifiedPages(edit, original, accepted, false);
            outputs = reports.values().stream().flatMap(report -> report.outputs().stream()).toList();
        } else {
            var published = publication(edit);
            expected.ifPresent(published::requireManifest);
            if (ledger.published != null) {
                require(ledger.published.manifestSha256().equals(published.manifest().manifestSha256()));
            }
            reports = published.reports();
            outputs = published.outputs();
        }
        var byId = new HashMap<String, String>();
        reports.forEach((page, report) -> report.outputs().forEach(item ->
                require(byId.put(item.objectId(), page) == null)));
        var receipts = new ArrayList<ArtifactReclaim>();
        for (var item : outputs) {
            var page = Objects.requireNonNull(byId.remove(item.objectId()));
            receipts.add(new ArtifactReclaim(export.jobId(), page, item.objectId(), item.opaqueUri(), item.sizeBytes(),
                    item.checksumSha256(), item.s3VersionId(), item.exactRevision()));
        }
        require(byId.isEmpty() && ledger.reserved.keySet().stream().allMatch(i -> i < receipts.size()));
        return List.copyOf(receipts);
    }

    private static int slot(Edit edit, ArtifactReclaim receipt) {
        return artifacts(edit, Optional.empty()).indexOf(receipt);
    }

    @Override public List<ArtifactReclaim> artifactReclaimCandidates(Key key, int limit, Instant now,
            Optional<GenerationManifest> manifest) {
        require(limit > 0);
        var edit = edit(key);
        if (!released(edit) || edit.ledger().export == null) return List.of();
        if (edit.ledger().published != null) require(manifest.isPresent());
        var all = artifacts(edit, manifest);
        var result = new ArrayList<ArtifactReclaim>();
        for (int i = 0; i < all.size() && result.size() < limit; i++) {
            if (!edit.ledger().reclaimed.containsKey(i)) result.add(all.get(i));
        }
        return List.copyOf(result);
    }

    @Override public boolean reserveArtifactReclaim(Key key, ArtifactReclaim receipt,
            ExactObjectRevision revision, Instant now) {
        var edit = edit(key);
        if (!released(edit) || edit.ledger().export == null) return false;
        int index = slot(edit, receipt);
        if (index < 0 || edit.ledger().reclaimed.containsKey(index)) return false;
        require(revision.matchesArtifact(java.net.URI.create(receipt.uri()), receipt.sizeBytes(), receipt.s3VersionId())
                && receipt.exactRevision().map(revision::equals).orElse(true));
        var candidate = DatasetLedger.reservation(revision);
        var old = edit.ledger().reserved.putIfAbsent(index, candidate);
        if (old != null) return old.equals(candidate);
        try {
            edit.commit();
            return true;
        } catch (TrainingDatasetClient.Conflict busy) {
            // Competing pins and stale revisions never authorize external deletion.
            return false;
        }
    }

    @Override public boolean artifactReclaimCurrent(Key key, ArtifactReclaim receipt, Instant now) {
        var edit = edit(key);
        if (!released(edit) || edit.ledger().export == null) return false;
        int index = slot(edit, receipt);
        return index >= 0 && !edit.ledger().reclaimed.containsKey(index);
    }

    @Override public boolean recordArtifactReclaimed(Key key, ArtifactReclaimCompletion completion, Instant now) {
        var edit = edit(key);
        if (edit.ledger().export == null) return false;
        int index = slot(edit, completion.receipt());
        if (index < 0 || !DatasetLedger.reservation(completion.evidence().revision())
                .equals(edit.ledger().reserved.get(index))) return false;
        var proof = completion.evidence();
        String result = proof.observation().name() + "/" + proof.absenceReason().name();
        var prior = edit.ledger().reclaimed.get(index);
        if (prior != null) return prior.equals(result);
        require(released(edit));
        edit.ledger().reclaimed.put(index, result);
        edit.commit();
        return true;
    }

    @Override public Version finishRetirement(Key key, Instant now) {
        var edit = edit(key);
        if (!released(edit)) return edit.current();
        if (edit.ledger().export != null) {
            var job=builds(edit).findJob(edit.tenant(),edit.ledger().export.jobId()).orElseThrow();
            if (job.state()==GenerationJobState.FAILED || artifacts(edit, Optional.empty()).size()!=edit.ledger().reclaimed.size()) return edit.current();
        }
        edit.ledger().phase = Phase.RETIRED;
        return edit.commit();
    }

    static com.fasterxml.jackson.databind.JsonNode definition(Edit edit) {
        return org.pangrova.common.json.CanonicalJsonMapper.readValueUnchecked(
                edit.document().logical().definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
    }

    private static DatasetExternalMediaManifest.Declaration media(Edit edit) {
        var original = definition(edit);
        var declaration = DatasetExternalMediaManifest.Declaration.readExact(original.required("external_media").toString());
        org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation.requirePage(original, declaration);
        return declaration;
    }

    private static void checkMedia(Edit edit, DatasetExternalMediaManifest.Declaration media,
            Set<String> selected) {
        var operation = edit.call();
        var files = operation.runtime().fileRegistryAuthority();
        var pending = new java.util.HashSet<>(selected);
        for (var member : media.members()) {
            if (!pending.remove(member.memberId())) continue;
            var stage = files.findFileSpaceById(member.stageId(), operation.deadline(), operation.workflow());
            var profile = files.findStorageProfileCurrent(member.profileName(), operation.deadline(),
                    operation.workflow());
            if (!(stage instanceof org.pangrova.metastore.client.FileRegistryAuthorityClient.Found<?> found)
                    || !(found.value() instanceof org.pangrova.metastore.client.FileRegistryAuthorityClient.FileSpaceSnapshot space)
                    || !(profile instanceof org.pangrova.metastore.client.FileRegistryAuthorityClient.Found<?> active)
                    || !(active.value() instanceof org.pangrova.metastore.client.FileRegistryAuthorityClient.StorageProfileSnapshot storage)
                    || space.spaceType() != org.pangrova.metastore.client.SourceFileRegistryIntentCodec.SpaceType.STAGE
                    || !space.external() || !member.stageRevision().equals(space.updatedAt())
                    || !member.profileName().equals(space.storageProfile())
                    || !member.profileIncarnation().equals(storage.incarnationId())
                    || member.profileRevision() != storage.revision()) {
                throw new SecurityException("Training Dataset Stage or storage profile changed");
            }
            // An immutable Stage declaration alone never proves a retained managed FILE copy.
            if (media.managedPublications().containsKey(member.memberId())) {
                throw new SecurityException("Missing retained FILE publication and exact copy ancestry");
            }
        }
        require(!selected.isEmpty() && pending.isEmpty());
    }

    private static DatasetMediaPageDeclaration.Header paged(Edit edit) {
        var root = definition(edit);
        require(edit.definition().strategy() == TrainingDatasetReadStrategy.SNAPSHOT);
        var header = DatasetMediaPageDeclaration.readHeader(root.required("external_media"));
        if (root.has("external_media_derivation")) {
            var recipe = root.required("external_media_derivation");
            DatasetDerivedMediaOutput.requireHeader(recipe, header);
            DatasetDerivedMediaOutput.requireSchema(recipe, edit.definition().outputSchemaSha256());
        }
        return header;
    }

    private static DatasetPagedMediaQualityDeclaration.Header quality(Edit edit) {
        var root = definition(edit);
        var policy = DatasetPagedMediaQualityDeclaration.readHeader(root.required("external_media_quality"), paged(edit));
        if (policy.validatorPlan() != null) {
            policy.validatorPlan().requireProducer(edit.key().id().tenantId(), edit.document().logical().ownerPrincipal());
        }
        return policy;
    }

    private static void original(Edit edit, String principal, Instant now) {
        require(edit.definition().retentionUntil().isAfter(now)
                && edit.document().logical().ownerPrincipal().equals(principal)
                && (edit.ledger().phase == Phase.ACQUIRING || edit.ledger().phase == Phase.SNAPSHOT));
    }

    private Edit retainedPages(Key key, Intent intent, Instant now) {
        var edit = edit(key);
        original(edit, intent.principal(), now);
        if (edit.current().pinState() != TrainingDatasetPinState.PINNED) {
            throw new IllegalStateException("Every exact retained logical source is required");
        }
        edit.live(intent, now);
        require(edit.ledger().paged.declarations.size() == paged(edit).pageCount());
        return edit;
    }

    @Override public void appendMediaDeclarationPage(Key key, String digest, String principal,
            DatasetMediaPageDeclaration.Page page, Instant now) {
        var edit = edit(key);
        original(edit, principal, now);
        require(edit.before().row().intent().isEmpty() && edit.document().logical().definitionSha256().equals(digest));
        var root = definition(edit);
        page.require(paged(edit));
        if (definition(edit).has("external_media_derivation")) {
            DatasetDerivedMediaOutput.requireCompletePage(page.declaration());
        }
        DatasetExternalMediaSourceAssociation.requirePage(root, page.declaration());
        require(root.has("external_media_quality") == (page.quality() != null));
        if (page.quality() != null) page.quality().require(quality(edit), page);
        edit.ledger().paged.append(page);
        edit.commit();
    }

    @Override public DatasetMediaPageDeclaration.Progress mediaDeclarationProgress(
            Key key, String principal, Instant now) {
        var edit = edit(key);
        original(edit, principal, now);
        var pages = edit.ledger().paged;
        var witness = pages.authority;
        return new DatasetMediaPageDeclaration.Progress(paged(edit), pages.declarations.size(), pages.proofs.size(),
                edit.current().state().name(), witness == null ? 0 : witness.generation(),
                witness == null ? 0 : witness.checkedPages(), pages.slices.size(),
                definition(edit).has("external_media_quality"), pages.scanned);
    }

    @Override public Optional<DatasetMediaPageDeclaration.Page> externalMediaDeclarationPage(Key key, int ordinal) {
        require(ordinal >= 0);
        return operation().find(key).map(row -> DatasetLedger.decode(row.row()).paged.declarations)
                .filter(pages -> ordinal < pages.size()).map(pages -> pages.get(ordinal));
    }

    @Override public Optional<Integer> externalMediaDeclarationOrdinal(Key key, String memberId) {
        return operation().find(key).flatMap(row -> DatasetLedger.decode(row.row()).paged.declarations.stream()
                .filter(page -> page.declaration().members().stream().anyMatch(m -> m.memberId().equals(memberId)))
                .map(DatasetMediaPageDeclaration.Page::ordinal).findFirst());
    }

    @Override public AuthorityCheck beginPagedMediaAuthority(Key key, Intent intent, String subjectSha256, Instant now) {
        var edit = retainedPages(key, intent, now);
        var witness = edit.ledger().paged.begin(edit.before().authorizationRevision(), subjectSha256);
        edit.commit();
        return witness;
    }

    @Override public Optional<DatasetMediaPageDeclaration.Page> nextPagedMediaProof(Key key, Intent intent, Instant now) {
        var pages = retainedPages(key, intent, now).ledger().paged;
        return pages.proofs.size() == pages.declarations.size() ? Optional.empty()
                : Optional.of(pages.declarations.get(pages.proofs.size()));
    }

    @Override public void requirePagedMediaPublicationCustody(Key key, Intent intent, int ordinal, Instant now) {
        var edit = retainedPages(key, intent, now);
        require(ordinal >= 0 && ordinal < edit.ledger().paged.declarations.size());
        checkPage(edit, ordinal);
    }

    static void checkPage(Edit edit, int ordinal) {
        var page = edit.ledger().paged.declarations.get(ordinal);
        page.require(paged(edit));
        if (definition(edit).has("external_media_derivation")) {
            DatasetDerivedMediaOutput.requireCompletePage(page.declaration());
        }
        DatasetExternalMediaSourceAssociation.requirePage(definition(edit), page.declaration());
        var members = page.declaration().members().stream().map(DatasetExternalMediaManifest.DeclaredMember::memberId)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        checkMedia(edit, page.declaration(), members);
    }

    @Override public void recordPagedMediaProof(Key key, Intent intent, int ordinal,
            DatasetExternalMediaManifest proof, Instant now) {
        var edit = retainedPages(key, intent, now);
        require(proof.retainThrough().equals(edit.definition().retentionUntil())
                && proof.definitionSha256().equals(edit.document().logical().definitionSha256()));
        checkPage(edit, ordinal);
        if (definition(edit).has("external_media_derivation")) DatasetDerivedMediaOutput.requireProofPage(proof);
        edit.ledger().paged.prove(ordinal, proof);
        edit.commit();
    }

    private Edit authorizedPages(Key key, Intent intent, AuthorityCheck witness, Instant now) {
        var edit = retainedPages(key, intent, now);
        edit.ledger().paged.current(witness, edit.before().authorizationRevision());
        return edit;
    }

    @Override public DatasetMediaPageDeclaration.Page pagedMediaAuthorityPage(Key key, Intent intent,
            AuthorityCheck witness, Instant now) {
        var pages = authorizedPages(key, intent, witness, now).ledger().paged;
        require(witness.checkedPages() < pages.proofs.size());
        return pages.declarations.get(witness.checkedPages());
    }

    @Override public AuthorityCheck recordPagedMediaAuthority(Key key, Intent intent, AuthorityCheck witness,
            int ordinal, Instant now) {
        var edit = authorizedPages(key, intent, witness, now);
        checkPage(edit, ordinal);
        var next = edit.ledger().paged.checked(ordinal);
        edit.commit();
        return next;
    }

    @Override public Optional<DatasetPagedMediaQualityDeclaration.ProofPage> nextPagedQualityProof(
            Key key, Intent intent, AuthorityCheck witness, Instant now) {
        var edit = authorizedPages(key, intent, witness, now);
        var pages = edit.ledger().paged;
        return pages.slices.size() == witness.checkedPages() ? Optional.empty()
                : Optional.of(pages.qualityPage(pages.slices.size(), quality(edit)));
    }

    @Override public int recordPagedQualityProof(Key key, Intent intent, AuthorityCheck witness,
            int ordinal, Map<String, String> verifiedSlices, Instant now) {
        var edit = authorizedPages(key, intent, witness, now);
        var pages = edit.ledger().paged;
        pages.recordSlices(pages.qualityPage(ordinal, quality(edit)), verifiedSlices);
        edit.commit();
        return pages.slices.size();
    }

    @Override public boolean advancePagedQualityScan(Key key, Intent intent, AuthorityCheck witness, Instant now) {
        var edit = authorizedPages(key, intent, witness, now);
        require(witness.checkedPages() == paged(edit).pageCount());
        boolean complete = edit.ledger().paged.scan(quality(edit));
        edit.commit();
        return complete;
    }

    @Override public Version markPagedSnapshotPublished(Key key, SnapshotPublication publication, Intent intent,
            AuthorityCheck witness, Instant now) {
        var edit = authorizedPages(key, intent, witness, now);
        require(!definition(edit).has("external_media_derivation"));
        return publishPages(edit, publication, intent, now);
    }

    @Override public Version markPagedDerivedSnapshotPublished(Key key, SnapshotPublication publication,
            Intent intent, AuthorityCheck output, DatasetDerivedMediaAuthority source, Instant now) {
        var edit = authorizedPages(key, intent, output, now);
        require(definition(edit).has("external_media_derivation")
                && output.subjectSha256().equals(source.subjectSha256()));
        DatasetDerivedSources.complete(edit, source);
        return publishPages(edit, publication, intent, now);
    }

    private static Version publishPages(Edit edit, SnapshotPublication publication, Intent intent, Instant now) {
        verifySnapshot(edit, publication, intent, now);
        var pages = edit.ledger().paged;
        pages.seal(paged(edit));
        for (int ordinal = 0; ordinal < pages.proofs.size(); ordinal++) checkPage(edit, ordinal);
        if (definition(edit).has("external_media_quality")) edit.ledger().quality = pages.quality(quality(edit));
        return publishSnapshot(edit, publication);
    }

    @Override public InlineMediaPublication beginInlineMediaPublication(Key key, SnapshotPublication publication,
            Intent intent) {
        var captured = edit(key);
        var declaration = media(captured);
        var selected = declaration.members().stream().map(DatasetExternalMediaManifest.DeclaredMember::memberId)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        return (manifest, quality, derivedAuthority, now) -> {
            var edit = captured;
            if (derivedAuthority.isPresent()) {
                // A bounded input page may have completed while the original output proof was in flight.
                var current = edit(key);
                require(current.before().authorizationRevision() == captured.before().authorizationRevision());
                var prior = DatasetLedger.decode(captured.before().row());
                prior.derived = derivedAuthority.orElseThrow();
                require(captured.before().row().withControl(prior.encode(captured.before().row()))
                        .equals(current.before().row()));
                edit = current;
            }
            verifySnapshot(edit, publication, intent, now);
            DatasetDerivedSources.inline(edit, manifest, derivedAuthority, now);
            var original = definition(edit);
            require(manifest.definitionSha256().equals(edit.document().logical().definitionSha256())
                    && manifest.retainThrough().equals(edit.definition().retentionUntil())
                    && original.has("external_media_quality") == quality.isPresent());
            declaration.require(manifest);
            checkMedia(edit, declaration, selected);
            quality.ifPresent(decision -> {
                var policy = original.required("external_media_quality");
                decision.requirePolicy(policy);
                decision.require(manifest.definitionSha256(), manifest.sha256(),
                        org.pangrova.ai.control.feature.DatasetDefinitionJson.fragmentSha256(policy),
                        manifest.members().size());
            });
            if (edit.ledger().media != null) {
                require(manifest.equals(edit.ledger().media)
                        && quality.equals(Optional.ofNullable(edit.ledger().quality)));
            }
            edit.ledger().media = manifest;
            edit.ledger().quality = quality.orElse(null);
            return publishSnapshot(edit, publication);
        };
    }

    @Override public void requireManagedExternalMediaPublication(Key key, Intent intent,
            String definitionSha256, Instant now) {
        var edit = edit(key);
        edit.live(intent, now);
        require(edit.ledger().phase == Phase.ACQUIRING && edit.document().logical().definitionSha256()
                .equals(definitionSha256) && edit.definition().strategy() == TrainingDatasetReadStrategy.SNAPSHOT);
        var declared = media(edit);
        checkMedia(edit, declared, declared.managedPublications().keySet());
    }

    private static boolean retained(Edit edit, String manifest, Instant now) {
        return edit.ledger().phase == Phase.SNAPSHOT && edit.definition().retentionUntil().isAfter(now)
                && edit.ledger().snapshot.manifestSha256().equals(manifest)
                && edit.current().pinState() == TrainingDatasetPinState.PINNED && edit.ledger().media != null;
    }

    @Override public void requireExternalMediaCustody(Key key, String manifest, String mediaRoot,
            Set<String> members, Instant now) {
        var edit = edit(key);
        require(retained(edit, manifest, now) && edit.ledger().media.sha256().equals(mediaRoot));
        checkMedia(edit, media(edit), members);
    }

    @Override public Optional<DatasetExternalMediaManifest> externalMedia(Key key) {
        return operation().find(key).map(record -> DatasetLedger.decode(record.row()).media);
    }

    @Override public Optional<DatasetExternalMediaQualityDecision> externalMediaQuality(Key key) {
        return operation().find(key).map(record -> DatasetLedger.decode(record.row()).quality);
    }

    @Override public Optional<DatasetExternalMediaManifest.Page> externalMediaPage(Key key, int ordinal) {
        require(ordinal >= 0);
        var current = operation().find(key);
        if (current.isEmpty()) return Optional.empty();
        var ledger = DatasetLedger.decode(current.orElseThrow().row());
        if (ledger.phase != Phase.SNAPSHOT) return Optional.empty();
        if (ledger.paged.root != null) {
            return ordinal >= ledger.paged.proofs.size() ? Optional.empty() : Optional.of(ledger.paged.published(ordinal));
        }
        return Optional.ofNullable(ledger.media).flatMap(root -> {
            int size = DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;
            int first = Math.multiplyExact(ordinal, size);
            int count = root.members().size();
            if (first >= count) return Optional.empty();
            return Optional.of(new DatasetExternalMediaManifest.Page(root.sha256(), root.definitionSha256(),
                    root.retainThrough(), count, ordinal, root.members().subList(first, Math.min(count, first + size))));
        });
    }

    @Override public DatasetExternalMediaAnnotation.Event appendExternalMediaAnnotation(Key key,
            DatasetExternalMediaAnnotation.Command command, String actor, Instant now) {
        var edit = edit(key);
        var target = command.target();
        require(retained(edit, target.manifestSha256(), now)
                && target.mediaRootSha256().equals(edit.ledger().media.sha256()));
        target.requireMember(edit.ledger().media.members().stream()
                .filter(member -> member.memberId().equals(target.memberId())).findFirst().orElseThrow());
        var events = edit.ledger().annotations;
        DatasetExternalMediaAnnotation.Event previous = null;
        for (var event : events) {
            if (event.command().eventId().equals(command.eventId())) {
                require(event.command().equals(command) && event.actor().equals(actor));
                return event;
            }
            if (event.command().annotationId().equals(command.annotationId())) previous = event;
        }
        command.requireTransition(previous, actor);
        if (command.withdrawalOf() != null) {
            command.requireHistoricalApproval(events.stream()
                    .filter(event -> command.withdrawalOf().equals(event.command().eventId())).findFirst().orElseThrow());
        }
        var recorded = new DatasetExternalMediaAnnotation.Event(command, actor, now);
        events.add(recorded);
        edit.commit();
        return recorded;
    }

    @Override public boolean externalMediaApprovalChainAvailable(Key key, String manifest, Instant now) {
        var edit = edit(key);
        return edit.before().lineageAvailable() && edit.definition().retentionUntil().isAfter(now)
                && edit.ledger().phase == Phase.SNAPSHOT && manifest.equals(edit.ledger().snapshot.manifestSha256())
                && edit.current().pinState() == TrainingDatasetPinState.PINNED;
    }

    @Override public DatasetDerivedMediaAuthority beginDerivedMediaAuthority(Key key, Intent intent,
            String subject, Instant now) {
        var edit = edit(key);
        edit.live(intent, now);
        return DatasetDerivedSources.begin(edit, subject, now);
    }

    @Override public DatasetDerivedMediaAuthority recordDerivedMediaAuthority(Key key, Intent intent,
            DatasetDerivedMediaAuthority expected, DatasetDerivedMediaAuthority.Cursor cursor, Instant now) {
        var edit = edit(key);
        edit.live(intent, now);
        return DatasetDerivedSources.record(edit, expected, cursor, now);
    }

    @Override public void requirePublishedDerivedMediaAuthority(Key key, String subject, Instant now) {
        var edit = edit(key);
        DatasetDerivedSources.published(edit, subject, Objects.requireNonNull(edit.ledger().derived), now);
    }

    @Override public boolean qualifiesOriginalOrdinaryAncestor(Key ancestor, String manifest, String execution,
            UserIdentity subject, Instant now) {
        var original = byRead(execution);
        if (original.isEmpty()) return false;
        var target = original.orElseThrow();
        if (target.key().equals(ancestor) || !target.tenant().equals(ancestor.id().tenantId())) return false;
        var row = target.before().row();
        if (row.holds().size() != 1 || row.holds().get(0).ordinaryIceberg().isEmpty()) return false;
        var admission = target.ledger().reads.get(execution);
        if (admission == null || admission.purpose() != null
                || admission.strategy() != TrainingDatasetReadStrategy.SNAPSHOT) return false;
        var edit = Edit.of(target.call(), target.call().require(ancestor));
        var stored = edit.before().row().holds();
        if (stored.size() != 1 || stored.get(0).ordinaryIceberg().isEmpty()) return false;
        require(target.before().readAuthorized() && !target.before().retired() && target.ledger().snapshot != null
                && target.ledger().snapshot.manifestSha256().equals(admission.manifest())
                && admission.key().equals(target.key()) && admission.principal().equals(subject.principal())
                && admission.expires().isAfter(now) && (admission.state() == TrainingDatasetReadState.PREPARING
                || admission.state() == TrainingDatasetReadState.ACTIVE) && edit.ledger().snapshot != null
                && edit.ledger().snapshot.manifestSha256().equals(manifest) && edit.before().row().principal().equals(subject.principal()));
        var leases = row.control().reads().stream().filter(v -> v.id().equals(execution)).toList();
        require(leases.size() == 1);
        target.call().client().requireOriginalAncestor(wireKey(ancestor), row.key(), execution, leases.get(0).identity(),
                ByteString.copyFrom(java.util.HexFormat.of().parseHex(admission.manifest())),
                ByteString.copyFrom(java.util.HexFormat.of().parseHex(manifest)), stored.get(0).identity(),
                target.call().deadline(), target.call().workflow());
        return true;
    }

    @Override public Optional<DatasetDerivedMediaAuthority> originalSnapshotAncestry(Key key, UserIdentity subject,
            String manifestSha256, Instant now) {
        var edit = edit(key);
        require(edit.before().row().principal().equals(subject.principal())
                && edit.ledger().phase == Phase.SNAPSHOT && edit.current().pinState() == TrainingDatasetPinState.PINNED
                && edit.definition().retentionUntil().isAfter(now) && edit.ledger().snapshot != null
                && manifestSha256.equals(edit.ledger().snapshot.manifestSha256()));
        DatasetDerivedSources.requireAuthority(edit, edit.before().lineageAvailable());
        var witness = Optional.ofNullable(edit.ledger().derived);
        witness.ifPresent(value -> DatasetDerivedSources.published(edit,
                DatasetDerivedMediaAuthority.subjectSha256(subject), value, now));
        return witness;
    }

    @Override public void requireCurrentPublishedDerivedMediaAuthority(Key key, UserIdentity subject,
            DatasetDerivedMediaAuthority expected, Instant now) {
        var edit = edit(key);
        require(edit.before().row().principal().equals(subject.principal()));
        DatasetDerivedSources.published(edit, DatasetDerivedMediaAuthority.subjectSha256(subject), expected, now);
    }
}
