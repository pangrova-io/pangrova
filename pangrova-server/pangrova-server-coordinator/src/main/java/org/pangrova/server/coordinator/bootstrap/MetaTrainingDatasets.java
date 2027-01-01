package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.protobuf.ByteString;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetDefinitions.OrdinaryLanceHolds;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogAclView;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.metastore.client.TrainingDatasetClient;
import org.pangrova.metastore.client.TrainingDatasetClient.Hold;
import org.pangrova.metastore.client.TrainingDatasetClient.Observed;
import org.pangrova.metastore.client.TrainingDatasetClient.Phase;
import org.pangrova.metastore.client.TrainingDatasetClient.Row;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;

/** The logical catalog and the physical source owners are projections of one Meta row. */
class MetaTrainingDatasets implements CoordinatorDataCatalog.DatasetOwner, OrdinaryLanceHolds {
    private static final Duration BUDGET = Duration.ofSeconds(10);
    private final Supplier<CoordinatorMetaRuntime> runtime;
    private final Supplier<MetaSourceObjects> physicalObjects;

    MetaTrainingDatasets(Supplier<CoordinatorMetaRuntime> runtime) {
        this(runtime, () -> null);
    }

    MetaTrainingDatasets(Supplier<CoordinatorMetaRuntime> runtime, Supplier<MetaSourceObjects> physicalObjects) {
        this.runtime = Objects.requireNonNull(runtime);
        this.physicalObjects = Objects.requireNonNull(physicalObjects);
    }

    boolean canReadGeneratedObjects() {return physicalObjects.get()!=null;}
    MetaSourceObjects generatedObjects() {return Objects.requireNonNull(physicalObjects.get(),"Exact generated source object route is unavailable");}

    @Override public org.pangrova.file.api.profile.CurrentStorageProfile profiles() {
        return new MetaStorageProfileRegistry(runtime.get());
    }

    @Override public TrainingDatasetLifecycleStore lifecycle() {
        return new MetaDatasetLifecycle(runtime, physicalObjects);
    }

    @Override public org.pangrova.coordinator.feature.TrainingDatasetStatementService.ExportOwner exports() {
        var jobs = new MetaGenerationJobs(runtime);
        return new org.pangrova.coordinator.feature.TrainingDatasetStatementService.ExportOwner(jobs, version ->
                jobs.published(version.definition().key().id().tenantId(), version.export().orElseThrow().jobId())
                        .map(MetaGenerationJobs.Published::manifest));
    }

    @Override public void acceptedReport(org.pangrova.generation.api.identity.GenerationJobKey job,
            org.pangrova.protocol.rest.task.TaskReportEvidence report) {
        if (!job.executionId().equals(report.report().getAttempt().getQueryOrJobId())) {
            throw new SecurityException("Training Dataset winner identity changed");
        }
        var call = operation();
        var selected = call.client().findJob(job.tenantId(), job.jobId(), call.deadline(), call.workflow());
        if (selected.isEmpty()) return;
        var current = selected.orElseThrow();
        var ledger = DatasetLedger.decode(current.row());
        var page = report.report().getArtifactWork().getPageId();
        if (!ledger.pages.contains(page)) throw new SecurityException("Foreign Training Dataset page");
        var winner = DatasetLedger.Winner.of(report);
        var old = ledger.winners.putIfAbsent(page, winner);
        if (old != null) {
            if (!old.equals(winner)) throw new SecurityException("Training Dataset winner changed");
            return;
        }
        if (ledger.phase != DatasetLedger.Phase.EXPORTING) {
            throw new IllegalStateException("Training Dataset can no longer accept an original page");
        }
        call.apply(selected, current.row().withControl(ledger.encode(current.row())));
    }

    record Document(TrainingDatasetVersion logical, Definition definition, List<DatasetSourceHold> holds) {
        Document {
            holds = List.copyOf(holds);
            if (!Sha256Digests.matchesSha256(logical.normalizedPlan(), logical.normalizedPlanSha256())
                    || !Sha256Digests.matchesSha256(logical.definitionJson().getBytes(StandardCharsets.UTF_8),
                            logical.definitionSha256())) {
                throw new IllegalArgumentException("Training Dataset plan or definition digest changed");
            }
            if (definition == null) {
                if (!holds.isEmpty()) throw new IllegalArgumentException("Missing retained Dataset definition");
            } else {
                if (!new Key(logical.id(), logical.version()).equals(definition.key())) {
                    throw new IllegalArgumentException("Training Dataset identity changed");
                }
                var root = CanonicalJsonMapper.readValueUnchecked(logical.definitionJson(), JsonNode.class);
                DatasetExternalMediaSourceAssociation.require(root);
                if (DatasetExternalMediaSourceAssociation.multi(root) && !definition.publicSnapshotVector()) {
                    throw new IllegalArgumentException("Multi-source media requires a public source vector");
                }
                holds = DatasetSourceHold.validate(holds, definition, logical.sourceSnapshots());
            }
        }

        private Row initial() {
            var key = new Key(logical.id(), logical.version());
            return new Row(wireKey(key), logical.ownerPrincipal(),
                    definition == null ? Instant.MAX : definition.retentionUntil(), bytes(this),
                    holds.stream().map(Document::originalHold).toList(), ByteString.EMPTY);
        }

        static Hold originalHold(DatasetSourceHold member) {
            return new Hold(member.source().id(), digest(member), Phase.ABSENT,
                    paimon(member), iceberg(member), lance(member), ordinaryIceberg(member));
        }

        private static Optional<TrainingDatasetClient.PaimonHold> paimon(DatasetSourceHold hold) {
            var source = hold.source();
            if (!org.pangrova.connector.api.enums.ConnectorFormat.PAIMON.formatName().equals(source.format())) {
                return Optional.empty();
            }
            var identity = org.pangrova.protocol.catalog.PaimonRetainedPublication.Reference.locator(hold.readIdentity());
            return Optional.of(new TrainingDatasetClient.PaimonHold(hold.owner(), java.util.UUID.fromString(source.uuid()),
                    Long.parseLong(source.snapshot()), identity.revision(),
                    ByteString.copyFrom(java.util.HexFormat.of().parseHex(identity.fingerprint()))));
        }

        private static Optional<TrainingDatasetClient.IcebergHold> iceberg(DatasetSourceHold hold) {
            return Optional.ofNullable(hold.generatedIceberg()).map(capture -> new TrainingDatasetClient.IcebergHold(hold.owner(),
                    java.util.UUID.fromString(hold.source().uuid()), Long.parseLong(hold.source().snapshot()),
                    capture.incarnation(), capture.revision(), ByteString.copyFrom(java.util.HexFormat.of().parseHex(capture.declarationSha256())),
                    ByteString.copyFrom(java.util.HexFormat.of().parseHex(hold.catalogSha256())),
                    ByteString.copyFrom(Sha256Digests.sha256().digest(hold.readIdentity().getBytes(StandardCharsets.UTF_8))),capture.targets()));
        }

        private static Optional<TrainingDatasetClient.OrdinaryIcebergHold> ordinaryIceberg(DatasetSourceHold hold) {
            return Optional.ofNullable(hold.ordinaryIceberg()).map(s -> {
                var hex = java.util.HexFormat.of();
                return new TrainingDatasetClient.OrdinaryIcebergHold(hold.owner(), java.util.UUID.fromString(hold.source().uuid()),
                        Long.parseLong(hold.source().snapshot()), s.incarnation(), s.revision(), s.headRevision(),
                        ByteString.copyFrom(hex.parseHex(s.headSha256())), ByteString.copyFrom(hex.parseHex(s.metadataSha256())),
                        ByteString.copyFrom(hex.parseHex(hold.catalogSha256())),
                        ByteString.copyFrom(Sha256Digests.sha256().digest(hold.readIdentity().getBytes(StandardCharsets.UTF_8))));
            });
        }

        private static Optional<TrainingDatasetClient.LanceHold> lance(DatasetSourceHold hold) {
            var source = hold.source();
            if (!"LANCE".equals(source.format()) || !hold.readIdentity()
                    .matches("lance-v1:[0-9a-f]{64}:[0-9a-f]{64}")) return Optional.empty();
            // The format table ID is the opaque physical ID, not Meta's internal object UUID.
            var original = hold.readIdentity().split(":", -1);
            var hex = java.util.HexFormat.of();
            return Optional.of(new TrainingDatasetClient.LanceHold(hold.owner(), source.uuid(),
                    Long.parseLong(source.snapshot()), ByteString.copyFrom(hex.parseHex(original[1])),
                    ByteString.copyFrom(hex.parseHex(original[2])),
                    ByteString.copyFrom(hex.parseHex(source.schemaFingerprint()))));
        }

        private static ByteString digest(DatasetSourceHold hold) {
            return ByteString.copyFrom(Sha256Digests.sha256().digest(bytes(hold).toByteArray()));
        }

        static <T> ByteString bytes(T value) {
            try {
                return ByteString.copyFrom(CanonicalJsonMapper.writeValueAsBytes(value));
            } catch (IOException failure) {
                throw new IllegalArgumentException("Invalid Training Dataset definition", failure);
            }
        }

        static Document decode(Row row) {
            try {
                var document = CanonicalJsonMapper.readValue(row.document().toByteArray(), Document.class);
                var initial = document.initial();
                if (!row.key().equals(initial.key()) || !row.expires().equals(initial.expires())
                        || !CanonicalJsonMapper.readTree(row.document().toStringUtf8()).equals(
                                CanonicalJsonMapper.readTree(initial.document().toStringUtf8()))
                        || row.intent().isEmpty() && !initial.principal().equals(row.principal())
                        || !row.holds().stream().map(h -> h.at(Phase.ABSENT)).toList().equals(initial.holds())) {
                    throw new IllegalStateException("Training Dataset logical and physical identities disagree");
                }
                for (int i = 0; i < row.holds().size(); i++) {
                    if (coLocated(row.holds().get(i))) requireOrdinaryMember(document, i);
                }
                return document;
            } catch (IOException malformed) {
                throw new IllegalStateException("Invalid Training Dataset document", malformed);
            }
        }
    }

    static String privateCreateStatement(TrainingDatasetVersion version,Definition definition,List<DatasetSourceHold> holds) {
        return new Document(version,definition,holds).initial().privateCreateStatement();
    }

    static TrainingDatasetClient.Key wireKey(Key key) {
        var id = key.id();
        return new TrainingDatasetClient.Key(id.tenantId(), id.catalogName(), id.schemaName(),
                id.datasetName(), key.version());
    }

    record Operation(CoordinatorMetaRuntime runtime, TrainingDatasetClient client, Instant deadline,
                             MetaCallDeadline workflow) {
        Optional<Observed> find(Key key) { return client.find(wireKey(key), deadline, workflow); }
        Observed require(Key key) {
            return find(key).orElseThrow(() -> new IllegalStateException("Training Dataset version missing"));
        }
        void apply(Optional<Observed> previous, Row next) {
            client.apply(runtime.sourceActor(deadline), previous, next, deadline, workflow);
        }
    }

    Operation operation() {
        var active = runtime.get();
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        return new Operation(active, active.sourcePublicationAuthority().trainingDatasets(),
                deadline, MetaCallDeadline.start(deadline, BUDGET));
    }

    void createTrainingDataset(TrainingDatasetVersion version) {
        operation().apply(Optional.empty(), new Document(version, null, List.of()).initial());
    }

    Optional<TrainingDatasetVersion> findTrainingDataset(TrainingDatasetId id, long version) {
        return operation().find(new Key(id, version)).map(value -> Document.decode(value.row()).logical());
    }

    @Override public Version createWithSources(TrainingDatasetVersion version, Definition definition,
            List<DatasetSourceHold> holds, boolean ifNotExists, Instant now) {
        if (!definition.retentionUntil().isAfter(now)) throw new IllegalArgumentException("Expired Dataset");
        var desired = new Document(version, definition, holds);
        var row = desired.initial();
        var call = operation();
        try {
            call.apply(Optional.empty(), row);
            return version(row, desired);
        } catch (TrainingDatasetClient.Conflict conflict) {
            if (!ifNotExists) throw conflict;
            var previous = call.require(definition.key()).row();
            var existing = Document.decode(previous);
            if (!definition.equals(existing.definition()) || !existing.holds().equals(desired.holds())
                    || !existing.logical().ownerPrincipal().equals(version.ownerPrincipal())
                    || !existing.logical().definitionSha256().equals(version.definitionSha256())
                    || !existing.logical().normalizedPlanSha256().equals(version.normalizedPlanSha256())) {
                throw new IllegalStateException("Existing Training Dataset content differs", conflict);
            }
            return version(previous, existing);
        }
    }

    @Override public Optional<Version> find(Key key) {
        var call = operation();
        return call.find(key).map(row -> MetaDatasetLifecycle.Edit.of(call,row).current());
    }

    @Override public List<SourceHoldStatus> sourceHolds(Key key) {
        return sourceHolds(operation().require(key).row());
    }

    static List<SourceHoldStatus> sourceHolds(Row row) {
        var document = Document.decode(row);
        if (document.definition() == null) throw new IllegalStateException("No retained Dataset sources");
        var ledger = DatasetLedger.decode(row);
        return IntStream.range(0, row.holds().size()).mapToObj(index -> new SourceHoldStatus(
                document.holds().get(index), ledger.state(document.holds().get(index), switch (row.holds().get(index).phase()) {
                    case ABSENT -> TrainingDatasetPinState.ABSENT;
                    case INTENDED, ENTERED -> TrainingDatasetPinState.INTENDED;
                    case PINNED -> TrainingDatasetPinState.PINNED;
                }))).toList();
    }

    static Version version(Row row, Document document) {
        var definition = Objects.requireNonNull(document.definition(), "Missing retained definition");
        var ledger = DatasetLedger.decode(row);
        if (row.intent().isEmpty()) {
            return ledger.version(definition, null, TrainingDatasetPinState.ABSENT);
        }
        var current = new Intent(row.principal(), DeferredAuthorizationScopeCodec.decode(row.intent().toByteArray()));
        checkIntent(document, row, current);
        var pins = row.holds().stream().allMatch(h -> h.phase() == Phase.PINNED)
                ? TrainingDatasetPinState.PINNED : TrainingDatasetPinState.INTENDED;
        return ledger.version(definition, current, pins);
    }

    private static ByteString encoded(Intent intent) {
        return ByteString.copyFrom(DeferredAuthorizationScopeCodec.encode(intent.authorizationScope()));
    }

    static void checkIntent(Document document, Row row, Intent expected) {
        DatasetSourceHold.requireAuthority(document.holds(), document.definition(), expected);
        if (!row.principal().equals(expected.principal()) || !row.intent().equals(encoded(expected))) {
            throw new SecurityException("Training Dataset publication scope changed");
        }
    }

    @Override public Version reservePublication(Key key, Intent intent, Instant now) {
        var call = operation();
        var previous = call.require(key);
        var row = previous.row();
        var document = Document.decode(row);
        if (document.definition() == null || row.control().stage() >= 4 || !row.expires().isAfter(now)) {
            throw new IllegalStateException("Missing or expired Training Dataset");
        }
        if (!row.intent().isEmpty()) {
            checkIntent(document, row, intent);
            return version(row, document);
        }
        DatasetSourceHold.requireAuthority(document.holds(), document.definition(), intent);
        var desired = new Row(row.key(), intent.principal(), row.expires(), row.document(),
                row.holds().stream().map(h -> h.at(Phase.INTENDED)).toList(), encoded(intent), row.control());
        call.apply(Optional.of(previous), desired);
        return version(desired, document);
    }

    static Row transition(Row row, int index, Phase next) {
        var holds = new ArrayList<>(row.holds());
        holds.set(index, holds.get(index).at(next));
        return new Row(row.key(), row.principal(), row.expires(), row.document(), holds, row.intent(), row.control());
    }

    /** A managed Blob selector is direct-read only. It cannot supply a materialized S3 input. */
    static boolean requiresLocalExport(DatasetSourceHold member) {
        return "LANCE".equals(member.source().format()) && member.source().location().startsWith("s3://");
    }

    static boolean coLocated(Hold hold) {
        return hold.lance().filter(TrainingDatasetClient.LanceHold::coLocated).isPresent();
    }

    private static void requireOrdinaryMember(Document document, int index) {
        var member = document.holds().get(index);
        if (Document.lance(member).isEmpty() || StorageObjectScope.requireRemoteProvider(member.source().location()) != StorageType.S3
                || org.pangrova.ai.control.feature.DatasetRealtimeHistorySelector.fromDefinition(document.logical()).isPresent()) {
            throw new SecurityException("Expected an original ordinary S3 Lance member");
        }
    }

    private static void requireDeclaration(Operation call, Observed selected, DatasetSourceHold member) {
        var row = selected.row();
        var names = member.source().id().split("\\.", -1);
        if (names.length != 3 || selected.retired()) throw new SecurityException("Missing original Dataset scope");
        var check = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT, names[0], names[1], names[2]);
        var permission = call.runtime().sourceCatalogAuthority().readCatalogAcl(row.key().tenant(), row.principal(),
                Optional.of(check), OptionalLong.of(selected.authorizationRevision()), call.deadline(), call.workflow());
        if (!(permission instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl acl) || !acl.observation().authorized()) {
            throw new SecurityException("Dataset Lance member is no longer visible");
        }
        var catalog = acl.observation().findCatalog(names[0]).orElseThrow();
        if (!"lance".equals(catalog.provider())) throw new SecurityException("Original Dataset catalog changed");
        var target = new LanceDeclarationClient.Name(row.key().tenant(), row.principal(), selected.authorizationRevision(),
                names[0], catalog.incarnation(), catalog.revision(), names[1], names[2]);
        var current = call.runtime().sourcePublicationAuthority().lanceDeclarations().datasetDeclaration(
                call.runtime().sourceActor(call.deadline()), target, selected, call.deadline(), call.workflow());
        if (!current.uri().equals(member.source().location()) || !current.physicalId().equals(member.source().uuid())
                || current.blobParent().isPresent() || current.parent().isEmpty()
                || current.parent().orElseThrow().manifest().revision().provider() != StorageType.S3) {
            throw new SecurityException("Dataset does not select the original ordinary Lance publication");
        }
        acl.requireLive();
    }

    @Override public Version confirmOrdinaryLanceHold(Key key, Intent intent, DatasetSourceHold member,
            Runnable verifySelection, Instant now) {
        Objects.requireNonNull(verifySelection).run();
        var call = operation();
        var selected = call.require(key);
        var row = selected.row();
        var document = Document.decode(row);
        checkIntent(document, row, intent);
        int index = document.holds().indexOf(member);
        if (index < 0 || row.intent().isEmpty() || row.control().stage() > 1 || !row.expires().isAfter(now)) {
            throw new IllegalStateException("Missing live ordinary Lance Dataset intent");
        }
        requireOrdinaryMember(document, index);
        var original = row.holds().get(index);
        if (!coLocated(original) && original.phase() != Phase.INTENDED) {
            throw new IllegalStateException("Cannot convert an issued external hold into an ordinary Lance claim");
        }
        requireDeclaration(call, selected, member);
        verifySelection.run();
        if (coLocated(original)) return version(row, document);
        var holds = new ArrayList<>(row.holds());
        holds.set(index, original.pinOrdinaryLance());
        var pinned = new Row(row.key(), row.principal(), row.expires(), row.document(), holds, row.intent(), row.control());
        call.apply(Optional.of(selected), pinned);
        return version(pinned, document);
    }

    @Override public boolean validateOrdinaryLanceHold(Version version, DatasetSourceHold member) {
        var call = operation();
        var selected = call.require(version.definition().key());
        var row = selected.row();
        var document = Document.decode(row);
        int index = document.holds().indexOf(member);
        if (index < 0 || !version.definition().equals(document.definition())
                || row.holds().get(index).phase() != Phase.PINNED || row.control().stage() >= 5) {
            throw new SecurityException("Dataset source is no longer held by this version");
        }
        checkIntent(document, row, version.intent().orElseThrow());
        if (!coLocated(row.holds().get(index))) {
            if (document.definition().strategy() == TrainingDatasetReadStrategy.MATERIALIZED
                    && requiresLocalExport(member)) {
                throw new SecurityException("An external pin cannot authorize an ordinary S3 Lance export");
            }
            return false;
        }
        requireDeclaration(call, selected, member);
        return true;
    }

    @Override public Version confirmSourceHold(Key key, Intent intent, DatasetSourceHold hold,
            Consumer<DatasetSourceHold> effect, Instant now) {
        Objects.requireNonNull(effect);
        var call = operation();
        var previous = call.require(key);
        var row = previous.row();
        var document = Document.decode(row);
        if (row.control().stage() >= 4 || !row.expires().isAfter(now) || row.intent().isEmpty()) {
            throw new IllegalStateException("Missing live Training Dataset intent");
        }
        checkIntent(document, row, intent);
        if (org.pangrova.ai.control.feature.DatasetRealtimeHistorySelector.fromDefinition(document.logical()).isPresent()) {
            throw new SecurityException("Event history must acquire its original Meta hold");
        }
        int index = document.holds().indexOf(hold);
        if (index < 0) throw new SecurityException("Foreign Training Dataset source");
        var phase = row.holds().get(index).phase();
        if (coLocated(row.holds().get(index)) || document.definition().strategy() == TrainingDatasetReadStrategy.MATERIALIZED
                && requiresLocalExport(hold)) {
            throw new SecurityException("Ordinary Lance requires its original hold path");
        }
        if (phase == Phase.PINNED) return version(row, document);
        if (phase != Phase.INTENDED) throw new IllegalStateException("Original source pin remains unresolved");
        var started = transition(row, index, Phase.ENTERED);
        call.apply(Optional.of(previous), started);
        call.workflow().requireLive();
        effect.accept(document.holds().get(index));
        var entered = call.require(key);
        if (!entered.row().equals(started)) throw new IllegalStateException("Source pin owner changed");
        var next = transition(started, index, Phase.PINNED);
        call.apply(Optional.of(entered), next);
        return version(next, document);
    }
}
