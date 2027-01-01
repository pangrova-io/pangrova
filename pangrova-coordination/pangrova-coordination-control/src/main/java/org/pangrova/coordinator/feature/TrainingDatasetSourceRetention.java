package org.pangrova.coordinator.feature;

import org.pangrova.connector.api.metadata.ManagedPaimonCatalogProperties;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.enums.RetainedSnapshotUse;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.feature.TrainingDatasetDefinitionValidator.SourceSelector;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.ObservedMetadata;
import org.pangrova.ai.control.feature.TrainingDatasetDefinitions.OrdinaryLanceHolds;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.DatasetRealtimeHistorySelector;
import org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.source.enums.ExactSourceLocatorKind;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceReleaseClaim;
import org.pangrova.ai.control.enums.TrainingDatasetReleaseAction;
import java.util.function.Consumer;
import org.pangrova.query.api.session.QuerySession;

import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Map;
import java.util.Optional;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;

/** Exact connector-level holds; the caller persists the independent dataset intent before pinning. */
final class TrainingDatasetSourceRetention {
    private final CatalogRegistry catalogs;
    private final Optional<TrainingDatasetStatementService.PaimonSourceAuthority> paimonSourceAuthority;

    private final Optional<OrdinaryLanceHolds> ordinaryLance;

    TrainingDatasetSourceRetention(CatalogRegistry catalogs,
            Optional<TrainingDatasetStatementService.PaimonSourceAuthority> paimonSourceAuthority) {
        this(catalogs, paimonSourceAuthority, Optional.empty());
    }

    TrainingDatasetSourceRetention(CatalogRegistry catalogs,
            Optional<TrainingDatasetStatementService.PaimonSourceAuthority> paimonSourceAuthority,
            Optional<OrdinaryLanceHolds> ordinaryLance) {
        this.ordinaryLance = Objects.requireNonNull(ordinaryLance);
        this.catalogs = Objects.requireNonNull(catalogs);
        this.paimonSourceAuthority = Objects.requireNonNull(paimonSourceAuthority);
    }

    record HeldSelection(DatasetSourceHold owner, ConnectorReadSelection selection) {}

    record SourceContext(SourceSelector selector, ConnectorSession connector,
            RetainedCatalogDeployment deployment, Optional<ObservedMetadata> paimon,
            boolean materializedVector, Optional<HeldSelection> held,
            Optional<java.util.function.Supplier<ObservedMetadata>> privateInitialCut) {
        SourceContext(SourceSelector selector, ConnectorSession connector, RetainedCatalogDeployment deployment,
                Optional<ObservedMetadata> paimon, boolean materializedVector, Optional<HeldSelection> held) {
            this(selector, connector, deployment, paimon, materializedVector, held, Optional.empty());
        }
        SourceContext(SourceSelector selector, ConnectorSession connector, RetainedCatalogDeployment deployment,
                Optional<ObservedMetadata> paimon, boolean materializedVector) {
            this(selector, connector, deployment, paimon, materializedVector, Optional.empty());
        }
    }

    /** Only an immutable, previously held single source can supply this protected compilation binding. */
    SourceContext heldContext(QuerySession session, SourceSelector selector, DatasetSourceHold hold) {
        var name = selector.name();
        var source = hold.source();
        if (!name.equals(name(source)) || !selector.snapshot().equals(source.snapshot())
                || !ConnectorFormat.LANCE.formatName().equals(source.format())
                || !source.location().startsWith("oss://")) {
            throw new IllegalStateException("Held selection differs from the original OSS Dataset source");
        }
        var budget = SplitPlanningBudget.standard();
        var declared = declarePartitionContext(session, selector, hold.owner(), hold.catalogSha256(), budget);
        if (!declared.member().equals(hold)) {
            throw new IllegalStateException("Retained OSS Dataset declaration differs from its original hold");
        }
        var context = declared.source();
        var connector = context.connector();
        var metadata = context.deployment().queryCatalog(connector).metadata();
        var selected = metadata.heldPartitionSelection(connector, declared.declaration().selection().handle(),
                SnapshotPinOwner.fromId(hold.owner()).requireTrainingDataset(), budget)
                .orElseThrow(() ->
                        new IllegalStateException("Retained OSS Dataset source lacks its independent Worker"));
        if (!hold.readIdentity().equals(selected.sourceIdentity())
                || selected.snapshotId().isEmpty()
                || !source.snapshot().equals(Long.toString(selected.snapshotId().orElseThrow()))
                || !selected.schemaIdentity().map(ConnectorReadSchemaIdentity::tableIdentity)
                        .or(() -> selected.handle().tableIdentity()).filter(expected(source)::equals).isPresent()) {
            throw new IllegalStateException("Held OSS Dataset declaration differs from the immutable version");
        }
        requireRetainedSnapshotUse(metadata, connector, selected, TrainingDatasetReadStrategy.SNAPSHOT);
        context.deployment().verifyCurrent();
        return new SourceContext(selector, connector, context.deployment(), Optional.empty(), false,
                Optional.of(new HeldSelection(hold, selected)));
    }

    record DeclaredPartitionContext(SourceContext source,
            ConnectorSnapshotMetadata.RetainedPartitionDeclaration declaration, DatasetSourceHold member,
            Optional<org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker> worker) {
        DeclaredPartitionContext(SourceContext source,
                ConnectorSnapshotMetadata.RetainedPartitionDeclaration declaration, DatasetSourceHold member) {
            this(source, declaration, member, Optional.empty());
        }

        SourceRetentionIdentity publication() {
            return SourceRetentionIdentity.from(declaration.publication());
        }

        String fingerprint() {
            var exact = declaration.publication();
            var table = member.source();
            var digest = Sha256Digests.sha256();
            for (String value : java.util.List.of("pangrova-dataset-original-partition-v1", member.catalogSha256(),
                    member.owner(), table.id(), table.snapshot(), table.format(), table.uuid(), table.location(),
                    table.schemaFingerprint(), member.readIdentity(), exact.tenant(), Long.toString(exact.generation()),
                    exact.membershipId(), HexFormat.of().formatHex(exact.manifestSha256()),
                    exact.manifestRelativePath(),
                    Long.toString(exact.manifestSize()), exact.namingScheme(), exact.exactRevisionScopeSha256(),
                    Long.toString(exact.acceptedOriginRevision()))) {
                Sha256Digests.updateUtf8Frame(digest, value);
            }
            return HexFormat.of().formatHex(digest.digest());
        }
    }

    /** First enrollment captures the current catalog; it cannot reopen an existing hold. */
    DeclaredPartitionContext capturePartitionContext(QuerySession session, SourceSelector selector, String owner) {
        var name = selector.name();
        var connector = SessionContextConverter.toConnectorSession(session, name.catalog(), name.schema());
        return declarePartitionContext(session, selector, owner, connector, captureDeployment(name, connector),
                SplitPlanningBudget.standard());
    }

    /** Reopens the exact registered catalog definition without reading provider bytes or granting a task. */
    DeclaredPartitionContext declarePartitionContext(QuerySession session, SourceSelector selector, String owner,
            String catalogSha256) {
        return declarePartitionContext(session, selector, owner, catalogSha256, SplitPlanningBudget.standard());
    }

    private DeclaredPartitionContext declarePartitionContext(QuerySession session, SourceSelector selector,
            String owner, String catalogSha256, SplitPlanningBudget budget) {
        var name = selector.name();
        var connector = SessionContextConverter.toConnectorSession(session, name.catalog(), name.schema());
        return declarePartitionContext(session, selector, owner, connector, deployment(name, connector, catalogSha256),
                budget);
    }

    private DeclaredPartitionContext declarePartitionContext(QuerySession session, SourceSelector selector,
            String owner, ConnectorSession connector, RetainedCatalogDeployment deployment,
            SplitPlanningBudget budget) {
        var name = selector.name();
        var metadata = deployment.queryCatalog(connector).metadata();
        var table = metadata.getTableHandle(connector, new SchemaTableName(name.schema(), name.table()));
        if (table == null) throw new IllegalStateException("Retained partition source disappeared");
        var asOf = table.withTimeTravelSnapshot(selector.snapshot());
        var descriptor = deployment.descriptor();
        var identity = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                descriptor.revision());
        var declared = metadata.retainedPartitionDeclaration(connector, asOf, budget)
                .orElseThrow(() -> new IllegalStateException("Retained partition source lacks its independent Worker"));
        var member = declaredPartitionHold(selector, session.tenantId(), identity, deployment.fingerprint(), owner,
                declared);
        requireRetainedSnapshotUse(metadata, connector, declared.selection(), TrainingDatasetReadStrategy.SNAPSHOT);
        deployment.verifyCurrent();
        return new DeclaredPartitionContext(
                new SourceContext(selector, connector, deployment, Optional.empty(), false), declared, member);
    }

    /** Observe one eligible OSS definition without acquiring a hold, starting a task or reading an object. */
    Optional<DeclaredPartitionContext> declarePublicOssBlobEnrollment(SourceContext context, String owner,
            TrainingDatasetReadService.OssBlobRestRole release) {
        return declarePublicOssEnrollment(context, owner,
                (publication, worker) -> release.requireDeclaredWorker(worker));
    }

    Optional<DeclaredPartitionContext> declarePublicOssTensorEnrollment(SourceContext context, String owner,
            org.pangrova.protocol.catalog.LanceOssTensorReadQualification release) {
        return declarePublicOssEnrollment(context, owner, (publication, worker) ->
                release.requireDeclaredWorker(publication,
                        CatalogExecutionBindingFactory.from(context.deployment().descriptor()), worker));
    }

    static boolean lanceOssContext(SourceContext context) {
        var descriptor = context.deployment().descriptor();
        return ConnectorFormat.LANCE.connectorId().equals(descriptor.provider())
                && descriptor.properties().getOrDefault("warehouse", "").startsWith("oss://");
    }

    private Optional<DeclaredPartitionContext> declarePublicOssEnrollment(SourceContext context, String owner,
            java.util.function.BiConsumer<org.pangrova.connector.api.metadata.AcceptedSourceSnapshot,
                    org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker> authorize) {
        if (!lanceOssContext(context)) return Optional.empty();
        var selector = context.selector();
        var name = selector.name();
        var connector = context.connector();
        var deployment = context.deployment();
        var metadata = deployment.queryCatalog(connector).metadata();
        var table = metadata.getTableHandle(connector, new SchemaTableName(name.schema(), name.table()));
        if (table == null || table.tableIdentity().filter(id -> id.location().startsWith("oss://")).isEmpty()) {
            return Optional.empty();
        }
        var witness = metadata.retainedPartitionEnrollment(connector, table.withTimeTravelSnapshot(selector.snapshot()),
                SplitPlanningBudget.standard()).orElseThrow(
                        () -> new IllegalStateException(
                                "Original OSS enrollment lacks signed selected-source evidence"));
        var declared = witness.declaration();
        authorize.accept(declared.publication(), witness.worker());
        var descriptor = deployment.descriptor();
        var accepted = declared.publication();
        if (descriptor.deploymentUse() != org.pangrova.metadata.api.enums.CatalogDeploymentUse.SERVING
                || !accepted.datasetUri().startsWith("oss://") || accepted.exactRevisionScopeSha256().isEmpty()) {
            throw new IllegalStateException("OSS Blob enrollment requires its original exact serving publication");
        }
        var identity = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                descriptor.revision());
        var member = declaredPartitionHold(selector, connector.getProperties().get("tenant_id"), identity,
                deployment.fingerprint(), owner, declared);
        if (!ConnectorFormat.LANCE.formatName().equals(member.source().format())) {
            throw new IllegalStateException("Public OSS Blob enrollment requires a Lance publication");
        }
        requireRetainedSnapshotUse(metadata, connector, declared.selection(), TrainingDatasetReadStrategy.SNAPSHOT);
        deployment.verifyCurrent();
        return Optional.of(new DeclaredPartitionContext(context, declared, member, Optional.of(witness.worker())));
    }

    /** Reopen the sealed catalog declaration under the enrolled Dataset owner, without reading any media. */
    RetainedBlobSource retainedBlobSource(Version version, QuerySession session, DatasetSourceHold hold) {
        requireOriginalBlobSource(version.definition().source(), hold.source(),
                version.definition().key().id().tenantId(), session.tenantId());
        if (!hold.source().location().startsWith("oss://")) {
            throw new IllegalArgumentException("Dataset Blob requires its original retained OSS source");
        }
        validateDeclaredHold(version, hold);
        var source = hold.source();
        var selector = new SourceSelector(name(source), source.snapshot());
        var declared = declarePartitionContext(session, selector, hold.owner(), hold.catalogSha256());
        if (!declared.member().equals(hold)) {
            throw new IllegalStateException("Dataset Blob declaration differs from the original held source");
        }
        return new RetainedBlobSource(declared.source(), declared.declaration().publication(),
                declared.declaration().selection(), version.definition().retentionUntil())
                .withOriginalHold(() -> validateDeclaredHold(version, hold));
    }

    /** Bind a public singleton to its original S3 source and immutable selected publication. */
    RetainedBlobSource publicBlobSource(Version version, QuerySession session, DatasetSourceHold hold) {
        var source = hold.source();
        requireOriginalBlobSource(version.definition().source(), source,
                version.definition().key().id().tenantId(), session.tenantId());
        if (!source.location().startsWith("s3://")) {
            throw new IllegalArgumentException("Public Dataset Blob requires its original managed Lance S3 source");
        }
        var name = name(source);
        var connector = SessionContextConverter.toConnectorSession(session, name.catalog(), name.schema());
        var deployment = deployment(name, connector, hold.catalogSha256());
        var metadata = deployment.queryCatalog(connector).metadata();
        var table = metadata.getTableHandle(connector, new SchemaTableName(name.schema(), name.table()));
        if (table == null) throw new IllegalStateException("Retained Blob source disappeared");
        var selection = metadata.bindRead(connector, table.withTimeTravelSnapshot(source.snapshot()));
        var identity = expected(source);
        if (!hold.readIdentity().equals(selection.sourceIdentity())
                || selection.snapshotId().isEmpty()
                || !source.snapshot().equals(Long.toString(selection.snapshotId().orElseThrow()))
                || selection.schemaIdentity().map(ConnectorReadSchemaIdentity::tableIdentity)
                        .or(selection.handle()::tableIdentity).filter(identity::equals).isEmpty()) {
            throw new IllegalStateException("Retained Blob source selection differs from the Dataset hold");
        }
        requireRetainedSnapshotUse(metadata, connector, selection, TrainingDatasetReadStrategy.SNAPSHOT);
        var publication = metadata.retainedPublication(connector, selection).orElseThrow();
        if (!publication.tenant().equals(session.tenantId())
                || !publication.deployment().equals(new SourceCatalogDeployment(deployment.descriptor().name(),
                        deployment.descriptor().incarnationId(), deployment.descriptor().revision()))
                || !source.snapshot().equals(Long.toString(publication.version()))
                || !identity.location().equals(publication.datasetUri())
                || !identity.formatTableUuid().equals(publication.tableId())
                || !identity.schemaFingerprint().equals(HexFormat.of().formatHex(publication.schemaSha256()))) {
            throw new IllegalStateException("Retained Blob publication differs from the Dataset hold");
        }
        deployment.verifyCurrent();
        return new RetainedBlobSource(new SourceContext(new SourceSelector(name, source.snapshot()), connector,
                deployment, Optional.empty(), false), publication, selection, version.definition().retentionUntil());
    }

    static void requireOriginalBlobSource(Source original, Source held, String datasetTenant, String callerTenant) {
        if (!datasetTenant.equals(callerTenant) || !original.equals(held)
                || !ConnectorFormat.LANCE.formatName().equals(held.format())) {
            throw new IllegalArgumentException("Dataset Blob must use its original same-tenant Lance source version");
        }
    }

    record RetainedBlobSource(SourceContext context, org.pangrova.connector.api.metadata.AcceptedSourceSnapshot
            publication, ConnectorReadSelection selection, java.time.Instant expiresAt, Runnable requireOriginalHold) {
        RetainedBlobSource(SourceContext context, org.pangrova.connector.api.metadata.AcceptedSourceSnapshot
                publication, ConnectorReadSelection selection, java.time.Instant expiresAt) {
            this(context, publication, selection, expiresAt, context.deployment()::verifyCurrent);
        }

        RetainedBlobSource withOriginalHold(Runnable hold) {
            return new RetainedBlobSource(context, publication, selection, expiresAt, () -> {
                requireOriginalHold.run();
                hold.run();
            });
        }

        void requireReadableAt(java.time.Instant now) {
            DatasetBlobSourceAdmission.requireReadableAt(expiresAt, now, requireOriginalHold);
        }
    }

    /** Only used after the original Dataset lifecycle has reserved the exact immutable hold intent. */
    void pinDeclaredPartition(DeclaredPartitionContext context, DatasetSourceHold member) {
        if (!context.member().equals(member)) {
            throw new IllegalStateException("Declared partition differs from its original hold intent");
        }
        var source = context.source();
        var name = source.selector().name();
        var deployment = source.deployment();
        deployment.requireExpected(member.catalogSha256()).verifyCurrent();
        var metadata = deployment.queryCatalog(source.connector()).metadata();
        var retained = provider(metadata, source.connector());
        var owner = SnapshotPinOwner.fromId(member.owner()).requireTrainingDataset();
        if (context.worker().isPresent()) {
            retained.pinDeclaredPartitionForWorker(name.catalog(), name.schema(), name.table(), owner,
                    expected(member.source()), context.publication(), context.worker().orElseThrow());
        } else {
            retained.pinDeclaredPartition(name.catalog(), name.schema(), name.table(), owner,
                    expected(member.source()), context.publication());
        }
        deployment.verifyCurrent();
    }

    /** Seals the catalog-only observation; no physical read or retention acquisition happens here. */
    static DatasetSourceHold declaredPartitionHold(SourceSelector selector, String tenant,
            SourceCatalogDeployment deployment, String fingerprint, String owner,
            ConnectorSnapshotMetadata.RetainedPartitionDeclaration declaration) {
        SnapshotPinOwner.fromId(owner).requireTrainingDataset();
        var publication = declaration.publication();
        var selected = declaration.selection();
        var name = selector.name();
        var identity = selected.schemaIdentity().map(ConnectorReadSchemaIdentity::tableIdentity)
                .or(() -> selected.handle().tableIdentity()).orElseThrow(
                        () -> new IllegalStateException("Retained Dataset declaration lacks exact table identity"));
        if (!deployment.catalog().equals(name.catalog()) || !publication.deployment().equals(deployment)
                || !publication.tenant().equals(tenant)
                || selected.declaration().declarationEvidence() != TableDeclarationEvidence.EXACT
                || !selected.declaration().metadata().table().equals(new SchemaTableName(name.schema(), name.table()))
                || selected.snapshotId().isEmpty() || selected.snapshotId().orElseThrow() != publication.version()
                || !selector.snapshot().equals(Long.toString(publication.version()))
                || !identity.hasFormatUuid() || !identity.formatTableUuid().equals(publication.tableId())
                || !identity.location().equals(publication.datasetUri())
                || !identity.schemaFingerprint().equals(HexFormat.of().formatHex(publication.schemaSha256()))) {
            throw new IllegalStateException("Retained Dataset declaration differs from its exact publication");
        }
        var source = new Source(name.toString(), selector.snapshot(), identity.format(), identity.formatTableUuid(),
                identity.location(), identity.schemaFingerprint());
        return new DatasetSourceHold(source, fingerprint, selected.sourceIdentity(), owner);
    }

    void validateDeclaredHold(Version version, DatasetSourceHold hold) {
        var source = hold.source();
        var name = name(source);
        var session = retainedSession(version, source);
        var deployment = deployment(name, session, hold.catalogSha256());
        var metadata = deployment.serving().getMetadata(session);
        provider(metadata, session).validateDeclaredRetainedSnapshot(name.catalog(), name.schema(), name.table(),
                source.snapshot(), SnapshotPinOwner.fromId(hold.owner()).requireTrainingDataset(), expected(source));
        deployment.verifyCurrent();
    }

    boolean privatePaimonCreator(QuerySession session) {
        return paimonSourceAuthority.filter(authority->authority.privateCreate(session)).isPresent();
    }

    SourceContext capturePrivatePaimon(QuerySession session, SourceSelector selector, String owner) {
        if (!privatePaimonCreator(session)) throw new SecurityException("Missing original private Dataset creator");
        var name=selector.name();
        var connector=SessionContextConverter.toConnectorSession(session,name.catalog(),name.schema());
        var deployment=qualificationDeployment(name,connector);
        var current=deployment.descriptor();
        if (!"paimon".equals(current.provider()) || current.deploymentUse()!=
                org.pangrova.metadata.api.enums.CatalogDeploymentUse.PRIVATE_RETAINED_METADATA) {
            throw new SecurityException("Private Dataset origin is not its retained Paimon source");
        }
        var identity=new SourceCatalogDeployment(current.name(),current.incarnationId(),current.revision());
        java.util.function.Supplier<ObservedMetadata> observe=()->{
            deployment.verifyCurrent();
            return requirePaimonAuthority().privateMetadata(identity,session,name.schema(),name.table(),
                    Long.parseLong(selector.snapshot()),owner);
        };
        return new SourceContext(selector,connector,deployment,Optional.of(observe.get()),false,Optional.empty(),Optional.of(observe));
    }

    void attestPrivatePaimon(QuerySession session, org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion version,
            org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition definition, java.util.List<DatasetSourceHold> members) {
        requirePaimonAuthority().attestPrivateCreate(session,version,definition,members);
    }

    SourceContext captureSourceContext(QuerySession session, SourceSelector selector, boolean qualification,
            boolean materializedVector) {
        requireSourceContextMode(qualification, materializedVector);
        var name = selector.name();
        var connector = SessionContextConverter.toConnectorSession(session, name.catalog(), name.schema());
        var deployment = qualification ? qualificationDeployment(name, connector) : captureDeployment(name, connector);
        return sourceContext(selector, connector, deployment, qualification, materializedVector);
    }

    SourceContext restoreSourceContext(QuerySession session, SourceSelector selector, boolean qualification,
            boolean materializedVector, DatasetSourceHold hold) {
        requireSourceContextMode(qualification, materializedVector);
        if (!hold.source().id().equals(selector.name().toString())
                || !hold.source().snapshot().equals(selector.snapshot())) {
            throw new IllegalArgumentException("Retained Dataset source differs from its registered selector");
        }
        var name = selector.name();
        var connector = SessionContextConverter.toConnectorSession(session, name.catalog(), name.schema());
        var deployment = qualification
                ? qualificationDeployment(name, connector).requireExpected(hold.catalogSha256())
                : deployment(name, connector, hold.catalogSha256());
        if (qualification && "paimon".equals(deployment.descriptor().provider()) && deployment.descriptor().deploymentUse()
                == org.pangrova.metadata.api.enums.CatalogDeploymentUse.PRIVATE_RETAINED_METADATA) {
            var current=deployment.descriptor();
            var identity=new SourceCatalogDeployment(current.name(),current.incarnationId(),current.revision());
            java.util.function.Supplier<ObservedMetadata> observe=()->{
                deployment.verifyCurrent();
                return requirePaimonAuthority().heldPrivateMetadata(identity,session.tenantId(),connector.getUser(),
                        name.schema(),name.table(),Long.parseLong(selector.snapshot()),hold.owner());
            };
            return new SourceContext(selector,connector,deployment,Optional.of(observe.get()),false,Optional.empty(),Optional.of(observe));
        }
        return sourceContext(selector, connector, deployment, qualification, materializedVector);
    }

    private static void requireSourceContextMode(boolean qualification, boolean materializedVector) {
        if (qualification && materializedVector) {
            throw new IllegalArgumentException("Materialized vectors require serving source contexts");
        }
    }

    private SourceContext sourceContext(SourceSelector selector, ConnectorSession connector,
            RetainedCatalogDeployment deployment, boolean qualification, boolean materializedVector) {
        boolean paimon = ConnectorFormat.PAIMON.connectorId().equals(deployment.descriptor().provider());
        if (paimon && !qualification) requireServingPaimon(deployment);
        Optional<ObservedMetadata> observed = paimon
                ? Optional.of(observePaimon(selector, connector, deployment)) : Optional.empty();
        return new SourceContext(selector, connector, deployment, observed, materializedVector);
    }

    /** Translate the actual connector-owned selection once, at the Coordinator boundary. */
    static DatasetRealtimeHistorySelector historySelector(RealtimeEventHistoryAuthority.Selection selection) {
        var publication = selection.base();
        return new DatasetRealtimeHistorySelector(historyQualifiedName(selection.key(), publication),
                SourceSnapshotCodec.publication(publication).identity(), publication.exactRevisionScopeSha256(),
                selection.commitFingerprint(), selection.stream(), selection.checkpoint(), selection.source());
    }

    private static String historyQualifiedName(SourceTableKey key,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot publication) {
        if (!key.tenant().equals(publication.tenant())) {
            throw new IllegalArgumentException("Retained event history differs from its original tenant");
        }
        return publication.deployment().catalog() + "." + key.table().schema() + "." + key.table().table();
    }

    /** The history-only base metadata selection never substitutes the connector's ordinary read binding. */
    record HistoryContext(SourceContext context, ConnectorSnapshotMetadata.RealtimeHistoryBase base,
            DatasetSourceHold hold) {
        RealtimeEventHistoryAuthority.Selection restore(DatasetRealtimeHistorySelector selector) {
            var name = context.selector().name();
            var key = new SourceTableKey(context.connector().getProperties().get("tenant_id"),
                    new SchemaTableName(name.schema(), name.table()));
            var publication = base.publication();
            var actual = SourceSnapshotCodec.publication(publication);
            selector.requireHold(hold);
            if (!selector.sourceId().equals(historyQualifiedName(key, publication))
                    || !selector.base().equals(actual.identity())
                    || !org.pangrova.common.crypto.Sha256Digests.equalSha256(
                            selector.exactScopeSha256(), actual.exactRevisionScopeSha256())
                    || !hold.source().uuid().equals(actual.tableId())
                    || !hold.source().location().equals(actual.datasetUri())) {
                throw new IllegalArgumentException("Retained event history differs from its original accepted source");
            }
            return new RealtimeEventHistoryAuthority.Selection(key, publication,
                    SnapshotPinOwner.fromId(hold.owner()), selector.commitFingerprint(), selector.stream(),
                    selector.checkpoint(), selector.source());
        }
    }

    HistoryContext restoreHistoryContext(QuerySession session, SourceSelector selector,
            DatasetRealtimeHistorySelector history, String owner, String catalogSha256,
            ConnectorSnapshotMetadata.RetainedEventDataset dataset) {
        var name = selector.name();
        var connector = SessionContextConverter.toConnectorSession(session, name.catalog(), name.schema());
        var context = historyContext(selector, owner, connector, deployment(name, connector, catalogSha256), dataset);
        context.restore(history);
        return context;
    }

    HistoryContext captureHistoryContext(QuerySession session, SourceSelector selector, String owner,
            ConnectorSnapshotMetadata.RetainedEventDataset dataset) {
        var name = selector.name();
        var connector = SessionContextConverter.toConnectorSession(session, name.catalog(), name.schema());
        return historyContext(selector, owner, connector, captureDeployment(name, connector), dataset);
    }

    private HistoryContext historyContext(SourceSelector selector, String owner, ConnectorSession connector,
            RetainedCatalogDeployment deployment, ConnectorSnapshotMetadata.RetainedEventDataset dataset) {
        var name = selector.name();
        if (!"2".equals(selector.snapshot()) && !"3".equals(selector.snapshot())) {
            throw new IllegalArgumentException("Expected the initialized or merged event history base");
        }
        var metadata = deployment.queryCatalog(connector).metadata();
        var key = new SourceTableKey(dataset.tenant(), new SchemaTableName(name.schema(), name.table()));
        var base = metadata.retainedRealtimeHistoryBase(connector, key, dataset)
                .orElseThrow(() -> new IllegalStateException("Source does not provide retained event history metadata"));
        if (!base.publication().tenant().equals(key.tenant())
                || !Long.toString(base.publication().version()).equals(selector.snapshot())
                || base.selection().snapshotId().orElseThrow() != base.publication().version()
                || !base.publication().deployment().equals(deployment.descriptor().sourceDeclaration().deployment())) {
            throw new SecurityException("Retained event history publication differs from the requested deployment");
        }
        var selected = base.selection();
        var identity = selected.schemaIdentity().map(ConnectorReadSchemaIdentity::tableIdentity)
                .or(() -> selected.handle().tableIdentity()).orElseThrow();
        var source = new Source(name.toString(), selector.snapshot(), identity.format(), identity.formatTableUuid(),
                identity.location(), identity.schemaFingerprint());
        var hold = new DatasetSourceHold(source, deployment.fingerprint(), selected.sourceIdentity(), owner);
        var context = new HistoryContext(new SourceContext(selector, connector, deployment, Optional.empty(), false),
                base, hold);
        deployment.verifyCurrent();
        return context;
    }

    /** Both enrollment and retained export require the original serving S3 metadata owner. */
    static void requireServingPaimon(RetainedCatalogDeployment deployment) {
        var descriptor = deployment.descriptor();
        var properties = descriptor.properties();
        if (!ConnectorFormat.PAIMON.connectorId().equals(descriptor.provider())
                || descriptor.deploymentUse()
                        != org.pangrova.metadata.api.enums.CatalogDeploymentUse.SERVING
                || !ManagedPaimonCatalogProperties.usesMeta(properties)
                || !properties.getOrDefault("warehouse", "").startsWith("s3://")) {
            throw new IllegalStateException("Serving Paimon Dataset inputs require the enrolled S3 catalog");
        }
    }

    private ObservedMetadata observePaimon(SourceSelector selector, ConnectorSession connector,
            RetainedCatalogDeployment deployment) {
        var descriptor = deployment.descriptor();
        var exact = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(), descriptor.revision());
        String tenant = connector.getProperties().get("tenant_id");
        var observed = requirePaimonAuthority().observe(exact, tenant, connector.getUser(), selector.name().schema(),
                selector.name().table(), Long.parseLong(selector.snapshot()));
        if (!exact.equals(observed.publication().root().deployment())
                || !tenant.equals(observed.publication().root().tenant())) {
            throw new IllegalStateException("Paimon Dataset observation belongs to another source owner");
        }
        deployment.verifyCurrent();
        return observed;
    }

    Map<QualifiedTableName, ConnectorReadSelection> selectContexts(java.util.List<SourceContext> contexts) {
        var selections = new java.util.LinkedHashMap<QualifiedTableName, ConnectorReadSelection>();
        for (var context : contexts) {
            var name = context.selector().name();
            var selected = context.held().map(HeldSelection::selection)
                    .or(() -> context.paimon().map(ObservedMetadata::selection))
                    .orElseGet(() -> selectOrdinary(name, context.connector()));
            selections.put(name, selected);
        }
        return Map.copyOf(selections);
    }

    Map<QualifiedTableName, SourceCatalogDeployment> metadataOnlyDeployments(java.util.List<SourceContext> contexts) {
        var deployments = new java.util.LinkedHashMap<QualifiedTableName, SourceCatalogDeployment>();
        for (var context : contexts) {
            context.paimon().ifPresent(observed ->
                    deployments.put(context.selector().name(), observed.publication().root().deployment()));
        }
        return Map.copyOf(deployments);
    }

    void verifySourceContext(SourceContext context) {
        context.deployment().verifyCurrent();
        if (context.paimon().isPresent() && !context.paimon().orElseThrow().equals(
                context.privateInitialCut().map(java.util.function.Supplier::get).orElseGet(()->
                        observePaimon(context.selector(), context.connector(), context.deployment())))) {
            throw new IllegalStateException("Paimon Dataset metadata changed during enrollment");
        }
    }

    /** The private source metadata authority is selected by the current tenant-visible format. */
    private RetainedCatalogDeployment qualificationDeployment(QualifiedTableName name, ConnectorSession session) {
        String tenant = session.getProperties().get("tenant_id");
        var descriptor = catalogs.requireRetainedSourceDescriptor(name.catalog(), tenant);
        return ConnectorFormat.PAIMON.connectorId().equals(descriptor.provider())
                ? RetainedCatalogDeployment.openPaimonMetadata(catalogs, name.catalog(), tenant)
                : captureDeployment(name, session);
    }

    ConnectorReadSelection selectOrdinary(QualifiedTableName name, ConnectorSession session) {
        return new org.pangrova.planner.metadata.catalog.PlanningReadBindingResolver(catalogs, session)
                .resolve(name.catalog(), name.schema(), name.table()).orElseThrow(
                        () -> new IllegalStateException("Dataset exact source disappeared: " + name));
    }

    Source observe(SourceContext context, TrainingDatasetReadStrategy strategy, ConnectorReadSelection selected) {
        if (context.held().isPresent()) {
            var held = context.held().orElseThrow();
            if (strategy != TrainingDatasetReadStrategy.SNAPSHOT
                    || !held.selection().withHandle(selected.handle()).equals(selected)) {
                throw new IllegalStateException("Compiled OSS Dataset differs from its original read selection");
            }
            context.deployment().verifyCurrent();
            return held.owner().source();
        }
        var selector = context.selector();
        if (context.paimon().isPresent() && strategy != TrainingDatasetReadStrategy.SNAPSHOT) {
            if (!context.materializedVector()) {
                throw new IllegalStateException("Paimon materialized input requires a retained source vector");
            }
            requireServingPaimon(context.deployment());
        }
        var source = context.paimon().isPresent()
                ? observePaimon(selector.name(), selector.snapshot(), context.paimon().orElseThrow(), selected)
                : observe(selector.name(), selector.snapshot(), context.connector(), strategy, selected,
                        context.deployment().fingerprint());
        // Exact partition receipt preparation is owned by the retained vector export dispatcher.
        if (strategy == TrainingDatasetReadStrategy.MATERIALIZED && !context.materializedVector()
                && ExactSourceReadContract.locatorKind(source.format()) == ExactSourceLocatorKind.MANIFEST_PARTITION) {
            throw new IllegalStateException("Retained partition materialization requires a source vector");
        }
        return source;
    }

    private Source observePaimon(QualifiedTableName name, String snapshot, ObservedMetadata observation,
            ConnectorReadSelection selected) {
        var publication = observation.publication();
        var root = publication.root();
        var observed = observation.selection();
        if (!observed.handle().tableIdentity().equals(selected.handle().tableIdentity())
                || !observed.withHandle(selected.handle()).equals(selected)
                || !name.catalog().equals(root.deployment().catalog()) || !name.schema().equals(root.schema())
                || !name.table().equals(root.table()) || !snapshot.equals(Long.toString(publication.snapshot()))) {
            throw new IllegalStateException("Dataset Paimon source differs from its exact observation");
        }
        return new Source(name.toString(), snapshot, ConnectorFormat.PAIMON.formatName(), root.tableUuid().toString(),
                root.scope().tableRoot(), root.schemaFingerprint());
    }

    Source observe(QualifiedTableName name, String snapshot, ConnectorSession session,
            TrainingDatasetReadStrategy strategy, ConnectorReadSelection selected, String catalogSha256) {
        var deployment = deployment(name, session, catalogSha256);
        var metadata = deployment.serving().getMetadata(session);
        if (!selected.declaration().metadata().table().equals(new SchemaTableName(name.schema(), name.table()))
                || selected.snapshotId().isEmpty()
                || !Long.toString(selected.snapshotId().getAsLong()).equals(snapshot)) {
            throw new IllegalStateException("Dataset read selection does not match its declared source version");
        }
        metadata.validateReadBinding(session, selected);
        var identity = selected.schemaIdentity().map(ConnectorReadSchemaIdentity::tableIdentity)
                .or(() -> selected.handle().tableIdentity()).orElseThrow(
                        () -> new IllegalStateException("Dataset selection lacks exact physical table identity"));
        if (!identity.hasFormatUuid()) {
            throw new IllegalStateException("Dataset source lacks accepted incarnation evidence");
        }
        requireRetainedSnapshotUse(metadata, session, selected, strategy);
        requireOrdinaryRetentionCapability(metadata, session, selected.handle());
        deployment.verifyCurrent();
        return new Source(name.toString(), snapshot, identity.format(), identity.formatTableUuid(),
                identity.location(), identity.schemaFingerprint());
    }

    /**
     * Ordinary Dataset enrollment requires a positive declaration from the selected
     * connector, independently of its qualified use of the selected snapshot.
     * The dedicated authoritative metadata path does not borrow ordinary capabilities.
     */
    static void requireOrdinaryRetentionCapability(ConnectorMetadata metadata, ConnectorSession session,
            ConnectorTableHandle selected) {
        if (!metadata.getTableCapabilities(session, selected).supportsSnapshotIsolation()) {
            throw new IllegalStateException(
                    "Dataset connector does not declare snapshot isolation for the selected table");
        }
        provider(metadata, session);
    }

    static void requireRetainedSnapshotUse(ConnectorMetadata metadata, ConnectorSession session,
            ConnectorReadSelection selected, TrainingDatasetReadStrategy strategy) {
        var use = switch (strategy) {
            case SNAPSHOT -> RetainedSnapshotUse.DIRECT_READ;
            case MATERIALIZED -> RetainedSnapshotUse.MATERIALIZATION_INPUT;
        };
        if (!metadata.retainedSnapshotUses(session, selected).contains(use)) {
            throw new IllegalStateException(
                    "Dataset retained read strategy is not qualified for this selected snapshot");
        }
    }

    /** A foreground split inspection must retain the caller's live query, never borrow the hold creator. */
    void requireQualifiedReadUse(QuerySession guarded, Version version, DatasetSourceHold hold,
            ConnectorReadSelection selected) {
        var name = name(hold.source());
        var key = PlanningSnapshotSelectors.tableKey(name.catalog(), name.schema(), name.table());
        var pin = guarded.snapshotReadFence().orElseThrow().requireSource(key);
        if (guarded.queryAuthority().orElseThrow().isClosed()
                || !version.definition().key().id().tenantId().equals(guarded.tenantId())
                || !Objects.equals(guarded.sourceSnapshots().get(key), pin.snapshot())
                || !hold.source().snapshot().equals(Long.toString(pin.snapshot()))
                || !hold.catalogSha256().equals(pin.catalogSha256())
                || !hold.readIdentity().equals(pin.sourceIdentity())
                || !pin.sourceIdentity().equals(selected.sourceIdentity())
                || selected.snapshotId().orElseThrow() != pin.snapshot()) {
            throw new SecurityException("Dataset source differs from the live query's retained selection");
        }
        var session = SessionContextConverter.toConnectorSession(guarded, name.catalog(), name.schema());
        var deployment = deployment(name, session, hold.catalogSha256());
        requireRetainedSnapshotUse(deployment.serving().getMetadata(session), session, selected,
                version.definition().strategy());
        deployment.verifyCurrent();
    }

    private TrainingDatasetStatementService.PaimonSourceAuthority requirePaimonAuthority() {
        return paimonSourceAuthority.orElseThrow(() ->
                new IllegalStateException("Authoritative Paimon Dataset metadata is unavailable"));
    }

    /** Only the connector's verified ordinary S3 closure qualifies. Managed Blob supports direct reads only. */
    static boolean ordinaryLance(DatasetSourceHold hold, SourceContext context, ConnectorReadSelection selected) {
        if (!ConnectorFormat.LANCE.formatName().equals(hold.source().format())
                || !hold.source().location().startsWith("s3://")) return false;
        if (context.paimon().isPresent() || !context.selector().name().equals(name(hold.source()))
                || !context.selector().snapshot().equals(hold.source().snapshot())
                || !selected.sourceIdentity().equals(hold.readIdentity())
                || !ConnectorFormat.LANCE.connectorId().equals(context.deployment().descriptor().provider())) {
            throw new IllegalStateException("Changed ordinary Lance Dataset selection");
        }
        context.deployment().requireExpected(hold.catalogSha256()).verifyCurrent();
        var metadata = context.deployment().serving().getMetadata(context.connector());
        var uses = metadata.retainedSnapshotUses(context.connector(), selected);
        context.deployment().verifyCurrent();
        if (!uses.contains(RetainedSnapshotUse.DIRECT_READ)) {
            throw new IllegalStateException("Lance Dataset source lost its original read qualification");
        }
        // Positive ordinary Lance handles alone require stable identities. A lost
        // publication scope must fail, never redirect that handle to an external pin.
        boolean ordinary = selected.handle().requiresStableRowIdentity();
        if (ordinary != uses.contains(RetainedSnapshotUse.MATERIALIZATION_INPUT)) {
            throw new IllegalStateException("Lance Dataset handle and retained publication scope disagree");
        }
        return ordinary;
    }

    void pin(DatasetSourceHold hold, SourceContext context) {
        if (!context.selector().name().equals(name(hold.source()))
                || !context.selector().snapshot().equals(hold.source().snapshot())) {
            throw new IllegalStateException("Dataset retained member differs from the selected source context");
        }
        context.deployment().requireExpected(hold.catalogSha256()).verifyCurrent();
        // The captured publication observation selects its own owner authority. A stored
        // format name is only a cohort/identity fence and cannot select an ordinary pin.
        var observed = context.paimon();
        if (observed.isEmpty()) {
            if (ConnectorFormat.PAIMON.formatName().equals(hold.source().format())) {
                throw new IllegalStateException("Authoritative Paimon Dataset observation is unavailable");
            }
            pin(hold.source(), hold.owner(), context.connector(), hold.catalogSha256());
            return;
        }
        var observation = observed.orElseThrow();
        var publication = observation.publication();
        var actual = observePaimon(context.selector().name(), context.selector().snapshot(),
                observation, observation.selection());
        if (!hold.source().equals(actual) || !hold.readIdentity().equals(publication.reference().readIdentity())) {
            throw new IllegalStateException("Paimon retained owner differs from the compiled Dataset member");
        }
        var authority = requirePaimonAuthority();
        var owner = SnapshotPinOwner.fromId(hold.owner());
        authority.pin(publication, owner);
        context.deployment().verifyCurrent();
    }

    Consumer<DatasetSourceHold> ownerValidator(Version version, java.util.List<SourceHoldStatus> members) {
        var statuses = new java.util.HashMap<DatasetSourceHold, SourceHoldStatus>();
        members.forEach(member -> statuses.put(member.hold(), member));
        return hold -> validate(version, Objects.requireNonNull(statuses.get(hold), "enrolled Dataset owner"),
                members.size());
    }

    /** Select the existing retained-publication authority for this enrolled owner. */
    boolean usesAuthoritativePublication(DatasetSourceHold hold) {
        return ConnectorFormat.PAIMON.formatName().equals(Objects.requireNonNull(hold,
                "enrolled Dataset source").source().format());
    }

    void validate(Version version, SourceHoldStatus member) {
        validate(version, member, 1);
    }

    void validate(Version version, SourceHoldStatus member, int memberCount) {
        var hold = member.hold();
        if (usesAuthoritativePublication(hold)) {
            PaimonDatasetRetainedSource.restore(version, member, catalogs, requirePaimonAuthority()::restore,
                    memberCount);
        } else {
            var session = retainedSession(version, hold.source());
            if (ConnectorFormat.LANCE.formatName().equals(hold.source().format())
                    && hold.source().location().startsWith("s3://")) {
                var owner = ordinaryLance.orElseThrow(() ->
                        new IllegalStateException("S3 Lance requires its original Dataset hold authority"));
                var deployment = deployment(name(hold.source()), session, hold.catalogSha256());
                boolean local = owner.validateOrdinaryLanceHold(version, hold);
                deployment.verifyCurrent();
                if (local) return;
                // Only an explicitly acknowledged external snapshot (e.g. Blob) may use its provider.
                if (version.definition().strategy() == TrainingDatasetReadStrategy.MATERIALIZED) {
                    throw new IllegalStateException("S3 Lance export lacks its original Meta hold");
                }
            }
            validate(hold.source(), hold.owner(), session, hold.catalogSha256());
        }
    }

    /** Verify the original authoritative namespace even when its selected file inventory is empty. */
    void requirePhysicalPublicationScope(Version version, SourceHoldStatus member,
            org.pangrova.filesystem.api.object.ObjectLocation route) {
        if (!usesAuthoritativePublication(member.hold())) return;
        var publication = PaimonDatasetRetainedSource.restore(version, member, catalogs,
                requirePaimonAuthority()::restore);
        if (!publication.root().scope().namespaceId().equals(route.revisionScopeSha256())) {
            throw new IllegalStateException("Physical Dataset scope differs from its original retained publication");
        }
    }

    /** Borrow the selected connector's exact publication metadata, including zero-partition inventories. */
    org.pangrova.connector.api.metadata.AcceptedSourceSnapshot requirePartitionPublication(
            Version version, SourceHoldStatus member, ConnectorReadSelection selected, ConnectorSession session) {
        var hold = member.hold();
        var deployment = deployment(name(hold.source()), session, hold.catalogSha256());
        var metadata = deployment.serving().getMetadata(session);
        requireRetainedSnapshotUse(metadata, session, selected, version.definition().strategy());
        var accepted = metadata.retainedPublication(session, selected).orElseThrow(() ->
                new IllegalStateException("Partition source lacks its accepted managed publication"));
        deployment.verifyCurrent();
        return accepted;
    }

    record HeldPartitions(org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RetainedPartitionSource
            source, Runnable verifyDeployment) implements AutoCloseable {
        @Override public void close() { source.close(); }
    }

    /** Borrow the original Dataset-owned provider cursor, without a normal scan or another hold. */
    HeldPartitions openHeldPartitions(Version version, SourceHoldStatus member,
            ConnectorReadSelection selected, ConnectorSession session,
            org.pangrova.connector.api.metadata.SplitPlanningBudget budget) {
        var hold = member.hold();
        var deployment = deployment(name(hold.source()), session, hold.catalogSha256());
        var metadata = deployment.serving().getMetadata(session);
        requireRetainedSnapshotUse(metadata, session, selected, version.definition().strategy());
        var source = metadata.openRetainedPartitionSource(session, selected,
                SnapshotPinOwner.fromId(hold.owner()).requireTrainingDataset(), budget).orElseThrow(() ->
                        new IllegalStateException("Selected source lacks an independently qualified retained cursor"));
        try {
            deployment.verifyCurrent();
            return new HeldPartitions(source, deployment::verifyCurrent);
        } catch (RuntimeException | Error failed) {
            try {
                source.close();
            } catch (RuntimeException | Error cleanup) {
                failed.addSuppressed(cleanup);
            }
            throw failed;
        }
    }

    /** Preserve the accepted membership proof for the caller's explicit descriptor use. */
    ConnectorReadSelection inspectPaimon(Version version, SourceHoldStatus member, Runnable checkpoint,
            Consumer<org.pangrova.protocol.catalog.PaimonRetainedFileRead> visitor) {
        return inspectPaimon(version, member, 1, checkpoint, visitor);
    }

    private ConnectorReadSelection inspectPaimon(Version version, SourceHoldStatus member, int memberCount,
            Runnable checkpoint, Consumer<org.pangrova.protocol.catalog.PaimonRetainedFileRead> visitor) {
        checkpoint.run();
        var authority = requirePaimonAuthority();
        var publication = PaimonDatasetRetainedSource.restore(version, member, catalogs, authority::restore,
                memberCount);
        var owner = SnapshotPinOwner.fromId(member.hold().owner());
        checkpoint.run();
        try {
            var selection = authority.inspect(publication.reference(), owner, checkpoint, file -> {
                if (!publication.equals(file.publication())) {
                    throw new IllegalStateException("Paimon file differs from the retained Dataset publication");
                }
                visitor.accept(file);
            });
            checkpoint.run();
            validate(version, member, memberCount);
            checkpoint.run();
            return selection;
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IllegalStateException("Paimon retained Dataset metadata inspection failed", failure);
        }
    }

    /** Only an enrolled, confirmed vector supplies the authoritative export reader. */
    RetainedTrainingExportSources.Member exportMember(Version version, SourceHoldStatus member,
            int memberCount, SourceContext context, Runnable checkOwner) {
        if (!usesAuthoritativePublication(member.hold())) {
            return new RetainedTrainingExportSources.Member(member.hold(), context.connector(), context.deployment());
        }
        if (!version.definition().retainedMaterializedVector(memberCount) || !context.materializedVector()
                || context.paimon().isEmpty()) {
            throw new IllegalStateException("Paimon export requires its confirmed materialized source vector");
        }
        requireServingPaimon(context.deployment());
        return new RetainedTrainingExportSources.Member(member.hold(), context.connector(), context.deployment(),
                Optional.of((checkpoint, visitor) -> inspectPaimon(version, member, memberCount, () -> {
                    checkOwner.run();
                    checkpoint.run();
                    context.deployment().verifyCurrent();
                }, visitor)));
    }

    boolean release(Version version, SourceReleaseClaim claim) {
        var hold = claim.hold();
        if (ConnectorFormat.PAIMON.formatName().equals(hold.source().format())) {
            requirePaimonAuthority().revoke(version.definition().key().id().tenantId(), hold);
            return true;
        }
        var session = retainedSession(version, hold.source());
        if (claim.action() == TrainingDatasetReleaseAction.REVOKE_UNCERTAIN) {
            return revokeUnconfirmed(hold.source(), hold.owner(), session, hold.catalogSha256());
        }
        unpin(hold.source(), hold.owner(), session, hold.catalogSha256());
        return true;
    }

    void pin(Source source, String ownerId, ConnectorSession session, String catalogSha256) {
        QualifiedTableName name = name(source);
        var deployment = deployment(name, session, catalogSha256);
        var metadata = deployment.serving().getMetadata(session);
        requireIncarnation(source, identity(metadata, name, session));
        SnapshotPinProvider provider = provider(metadata, session);
        SnapshotPinOwner owner = SnapshotPinOwner.fromId(ownerId);
        provider.pinRetainedSnapshot(name.catalog(), name.schema(), name.table(),
                source.snapshot(), owner, expected(source));
        provider.validateRetainedSnapshot(name.catalog(), name.schema(), name.table(), source.snapshot(), owner,
                expected(source));
        requireIncarnation(source, identity(metadata, name, session));
        deployment.verifyCurrent();
    }

    void validate(Source source, String ownerId, ConnectorSession session, String catalogSha256) {
        QualifiedTableName name = name(source);
        var deployment = deployment(name, session, catalogSha256);
        var metadata = deployment.serving().getMetadata(session);
        requireIncarnation(source, identity(metadata, name, session));
        provider(metadata, session).validateRetainedSnapshot(name.catalog(), name.schema(), name.table(),
                source.snapshot(), SnapshotPinOwner.fromId(ownerId), expected(source));
        requireIncarnation(source, identity(metadata, name, session));
        deployment.verifyCurrent();
    }

    void unpin(Source source, String ownerId, ConnectorSession session, String catalogSha256) {
        QualifiedTableName name = name(source);
        var deployment = deployment(name, session, catalogSha256);
        var metadata = deployment.serving().getMetadata(session);
        // The provider owns the exact physical guard; a same-name replacement is not the owner of this hold.
        provider(metadata, session).unpinRetainedSnapshot(name.catalog(), name.schema(), name.table(),
                source.snapshot(), SnapshotPinOwner.fromId(ownerId), expected(source));
        deployment.verifyCurrent();
    }

    boolean revokeUnconfirmed(Source source, String owner, ConnectorSession session, String catalogSha256) {
        var name = name(source);
        var deployment = deployment(name, session, catalogSha256);
        var metadata = deployment.serving().getMetadata(session);
        boolean revoked = provider(metadata, session).revokeUnconfirmedRetainedSnapshot(
                name.catalog(), name.schema(), name.table(), source.snapshot(),
                SnapshotPinOwner.fromId(owner), expected(source));
        deployment.verifyCurrent();
        return revoked;
    }

    private static TableIdentity expected(Source source) {
        return new TableIdentity(source.format(), source.uuid(), source.location(), source.schemaFingerprint());
    }

    RetainedCatalogDeployment deployment(QualifiedTableName name, ConnectorSession session, String expected) {
        requireConnectorScope(name, session);
        return requireDeployment(name, session.getProperties().get("tenant_id"), expected);
    }

    private RetainedCatalogDeployment captureDeployment(QualifiedTableName name, ConnectorSession session) {
        requireConnectorScope(name, session);
        return RetainedCatalogDeployment.open(catalogs, name.catalog(), session.getProperties().get("tenant_id"));
    }

    private static void requireConnectorScope(QualifiedTableName name, ConnectorSession session) {
        if (!name.catalog().equals(session.getCatalog().orElse(null))
                || !name.schema().equals(session.getSchema().orElse(null))) {
            throw new IllegalStateException("Training Dataset connector scope differs from its source");
        }
    }

    /** Physical reads must match the tenant's current deployment, serving handle and original source hold. */
    static Optional<CatalogDescriptor> physicalDeployment(CatalogRegistry catalogs, Version version,
            Source source, String expected) {
        String catalog = name(source).catalog();
        var current = catalogs.requireVisibleDescriptor(catalog, version.definition().key().id().tenantId());
        var handle = catalogs.getCatalog(catalog);
        if (current.state() != CatalogState.ACTIVE || handle.getState() != CatalogState.ACTIVE
                || !current.equals(handle.getDescriptor())
                || !Sha256Digests.matchesSha256(CatalogExecutionBindingFactory.from(current).toByteArray(), expected)) {
            return Optional.empty();
        }
        return Optional.of(current);
    }

    RetainedCatalogDeployment requireDeployment(QualifiedTableName name, String tenant, String expected) {
        return RetainedCatalogDeployment.open(catalogs, name.catalog(), tenant).requireExpected(expected);
    }

    private static SnapshotPinProvider provider(ConnectorMetadata metadata, ConnectorSession session) {
        return metadata.getDatasetSourceHoldPinProvider(session)
                .orElseThrow(() -> new IllegalStateException("Connector does not provide durable snapshot holds"));
    }

    private static TableIdentity identity(ConnectorMetadata metadata, QualifiedTableName name,
            ConnectorSession session) {
        var handle = metadata.getTableHandle(session, new SchemaTableName(name.schema(), name.table()));
        if (handle == null) {
            throw new IllegalStateException("Training Dataset source table disappeared");
        }
        return metadata.getTableIdentity(session, handle).orElseThrow(
                () -> new IllegalStateException("Training Dataset source does not prove physical table identity"));
    }

    private static void requireIncarnation(Source expected, TableIdentity actual) {
        if (!expected.format().equals(actual.format()) || !expected.uuid().equals(actual.formatTableUuid())
                || !expected.location().equals(actual.location())) {
            throw new IllegalStateException("Training Dataset source table incarnation changed");
        }
    }

    /** Only the persisted exact version supplies the connector scope for maintenance. */
    static ConnectorSession retainedSession(Version version) {
        return retainedSession(version, version.definition().source());
    }

    static ConnectorSession retainedSession(Version version, Source source) {
        var name = name(source);
        String tenant = version.definition().key().id().tenantId();
        String principal = version.intent().orElseThrow().principal();
        return new RetainedSession(principal, tenant, name.catalog(), name.schema());
    }

    private record RetainedSession(String principal, String tenant, String catalog, String schema)
            implements ConnectorSession {
        @Override public String getUser() { return principal; }
        @Override public Optional<String> getCatalog() { return Optional.of(catalog); }
        @Override public Optional<String> getSchema() { return Optional.of(schema); }
        @Override public Map<String, String> getProperties() {
            return Map.of("tenant_id", tenant, "catalog", catalog, "schema", schema);
        }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
    }

    static QualifiedTableName name(Source source) {
        String[] parts = source.id().split("\\.", -1);
        if (parts.length != 3 || java.util.Arrays.stream(parts).anyMatch(String::isBlank)) {
            throw new IllegalStateException("Training Dataset stored source identity is invalid");
        }
        return new QualifiedTableName(parts[0], parts[1], parts[2]);
    }
}
