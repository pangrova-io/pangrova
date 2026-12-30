package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.enums.PaimonRetainedCompactionCohort;
import org.pangrova.protocol.catalog.enums.PaimonLookupChangeKind;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.schema.SchemaValidation;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.connector.paimon.read.PaimonRowExtractor;
import org.pangrova.connector.paimon.schema.PaimonSchemaBuilder;
import org.pangrova.connector.paimon.write.PaimonRowConverter;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonAppendAuthority;
import org.pangrova.protocol.catalog.PaimonCatalogCommit;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.RecordedCompactionPlanningFactory;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.catalog.PaimonOssLogicalReadSource;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonFixedIssuedOutputs;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonAppendSelection;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.types.value.TypedRow;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

/** Private bundled format service. Does not open the mutable public SDK catalog or qualify a Native route. */
@Internal
public final class PaimonSdkCatalogFormat implements PaimonCatalogFormat {
    private static final Set<String> MOW_OPTIONS = Set.of(
            "deletion-vectors.enabled", "deletion-vectors.merge-on-read");
    private static final Set<String> OPTIONS = Set.of("primary-key", "partition-by", "bucket", "bucket-key",
            "file.format", "manifest.merge-min-count", "write-only", "changelog-producer");
    private static final PaimonCatalogAppendSession.Limits LIMITS = new PaimonCatalogAppendSession.Limits(
            256L * 1024 * 1024, PaimonWriteStage.MAX_SPOOL_BYTES, 64L * 1024 * 1024,
            4096, PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS,
            PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS, PaimonRetainedPublication.MAX_SDK_IDENTITY_BYTES);

    private final PaimonRetainedCompactionCohort compactionCohort;

    public PaimonSdkCatalogFormat() {
        this(PaimonRetainedCompactionCohort.ORIGINAL);
    }

    private PaimonSdkCatalogFormat(PaimonRetainedCompactionCohort compactionCohort) {
        this.compactionCohort = compactionCohort;
    }

    @Override public RecordedCompactionPlanningFactory.Lease open(CompactionPlanningRequest request,
            PaimonCompactionAuthority.Provider provider, Map<String, String> resolved, Runnable checkpoint) {
        return qualified(request, provider, resolved, checkpoint);
    }

    @Override public CompactionMaintenance.Publication recoverCompaction(CompactionPlanningRequest request,
            PaimonCompactionAuthority.Provider provider, Map<String, String> resolved, CompactionPlan plan,
            CompactionMaintenance.SettlementSource settlements, Runnable checkpoint) {
        if (!request.budget().equals(plan.budget()) || !request.table().equals(plan.table())
                || !request.run().equals(plan.run())) {
            throw new SecurityException("Paimon recovery differs from the accepted plan");
        }
        try (var maintenance = qualified(request, provider, resolved, checkpoint)) {
            return maintenance.publishRecovered(plan, settlements, checkpoint);
        }
    }

    private PaimonRetainedCompactionMaintenance qualified(CompactionPlanningRequest request,
            PaimonCompactionAuthority.Provider provider, Map<String, String> resolved, Runnable checkpoint) {
        checkpoint.run();
        var authority = provider.paimonCompactionAuthority();
        var source = authority.inspect(request.key(), request.principal(), request.run());
        if (!request.matchesDeployment(source.declaration())) {
            throw new SecurityException("Paimon maintenance belongs to another deployment");
        }
        var table = org.apache.paimon.schema.TableSchema.fromJson(source.seed().json());
        var selected = new PaimonServingCatalog.Selected(source.publication(), source.seed(), source.declaration());
        var cohort = PaimonRetainedCompactionCohort.ORIGINAL;
        if (PaimonManifestClosure.supportsLookupMor(table)) {
            if (!provider.paimonLookupMorCompactionQualification()
                    .qualifies(source.declaration(), source.publication())) {
                throw new SecurityException("Unqualified Paimon LOOKUP maintenance");
            }
            cohort = PaimonRetainedCompactionCohort.LOOKUP_MOR;
        } else if (PaimonManifestClosure.supportsDynamicHash(table)) {
            if (!provider.paimonDynamicHashQualification()
                    .qualifies(source.declaration(), source.publication())) {
                throw new SecurityException("Unqualified Paimon dynamic maintenance");
            }
            cohort = PaimonRetainedCompactionCohort.DYNAMIC_HASH;
        } else if (PaimonRetainedMowScan.supports(table)) {
            if (!provider.paimonMowCompactionQualification().qualifies(source.declaration(), request.tenant())) {
                throw new SecurityException("Unqualified Paimon MOW maintenance");
            }
            cohort = PaimonRetainedCompactionCohort.FIXED_MOW;
        }
        var target = new PaimonRetainedCompactionMaintenance.Target(request.key(), request.principal(),
                request.run(), selected);
        var drafts = Path.of(resolved.getOrDefault("temp-dir", PaimonConnectorFactory.defaultTempDir()))
                .toAbsolutePath().normalize();
        checkpoint.run();
        return new PaimonRetainedCompactionMaintenance(target, authority, resolved, drafts,
                org.pangrova.filesystem.api.object.ObjectStoreProviders::openExplicit, cohort);
    }

    @Override public org.pangrova.protocol.maintenance.CompactionCatalogFormat<PaimonCompactionAuthority.WorkerAccess>
            withMowCompaction() {
        return new PaimonSdkCatalogFormat(PaimonRetainedCompactionCohort.FIXED_MOW);
    }

    @Override
    public PaimonSdkCatalogFormat withDynamicHashCompaction() {
        return new PaimonSdkCatalogFormat(PaimonRetainedCompactionCohort.DYNAMIC_HASH);
    }

    @Override
    public PaimonSdkCatalogFormat withLookupMorCompaction() {
        return new PaimonSdkCatalogFormat(PaimonRetainedCompactionCohort.LOOKUP_MOR);
    }

    @Override
    public void verifyCompactionProposal(PaimonCompactionAuthority.Recorded recorded, PaimonCatalogProposal proposal) {
        var admitted = recorded.admission();
        var source = admitted.publication();
        var plan = new PaimonStagedObject.Plan(source.root(), source.revision(), source.snapshot(),
                admitted.fingerprint());
        var head = PaimonCatalogAppendSession.head(source.root(), source.revision(), source.snapshot());
        var parent = PaimonOriginalAppendParent.from(head, source.root(), source.root().schemaFingerprint(),
                java.util.Optional.of(admitted.source()));
        PaimonPreparedCompactionCommit.requireProposal(plan, parent.snapshotUuid(), proposal);
    }

    @Override
    public PaimonRetainedPublication prepareRecoveredCompaction(CompactionPlan plan,
            PaimonCompactionAuthority.OriginalSource source, PaimonCompactionAuthority.Preparation preparation,
            Map<String, String> resolvedCatalog, Runnable checkpoint) throws Exception {
        return prepareRecoveredCompaction(plan, source, preparation, resolvedCatalog, false, checkpoint);
    }

    @Override
    public PaimonRetainedPublication prepareRecoveredCompaction(CompactionPlan plan,
            PaimonCompactionAuthority.OriginalSource source, PaimonCompactionAuthority.Preparation preparation,
            Map<String, String> resolvedCatalog, boolean qualifiedMow, Runnable checkpoint) throws Exception {
        var recorded = source.recorded();
        boolean dynamic = compactionCohort == PaimonRetainedCompactionCohort.DYNAMIC_HASH;
        boolean lookup = compactionCohort == PaimonRetainedCompactionCohort.LOOKUP_MOR;
        if ((dynamic || lookup) && qualifiedMow) {
            throw new IllegalArgumentException("Independent Paimon recovery cannot use the original MOW role");
        }
        boolean mow = PaimonRetainedMowScan.supports(org.apache.paimon.schema.TableSchema.fromJson(
                recorded.admission().seed().json()));
        if (mow && !qualifiedMow) {
            throw new UnsupportedOperationException("Original MOW metadata preparation lacks its independent role");
        }
        if (!recorded.equals(preparation.completed().recorded()) || !plan.run().equals(recorded.admission().run())
                || plan.budget().maxInputBytesPerGroup() == Long.MAX_VALUE
                || plan.budget().maxWorkingSetBytesPerGroup() == Long.MAX_VALUE
                || plan.budget().maxOutputBytesPerGroup() > PaimonWriteStage.MAX_SPOOL_BYTES) {
            throw new IllegalArgumentException("Paimon recovery requires the finite original compaction admission");
        }
        var scope = recorded.admission().publication().root().scope();
        var location = PaimonObjectStoreCatalog.retainedRoute(resolvedCatalog, scope.tableRoot());
        PaimonCatalogAppendSession.requireRetainedRoute(scope, location);
        var groupBudget = new PaimonCompactionGroupBudget(PaimonManifestClosure.Budget.MAX_OBJECTS,
                plan.budget().maxInputBytesPerGroup(), PaimonManifestClosure.Budget.MAX_OBJECTS,
                plan.budget().maxOutputBytesPerGroup());
        var drafts = Path.of(resolvedCatalog.getOrDefault("temp-dir", PaimonConnectorFactory.defaultTempDir()))
                .toAbsolutePath().normalize();
        Files.createDirectories(drafts);
        var local = Files.createTempDirectory(drafts, "paimon-compact-recovery-");
        try (var opening = new PaimonRetainedCompactionPlanning.Opening()) {
            var cohort = dynamic || lookup ? compactionCohort
                    : mow ? PaimonRetainedCompactionCohort.FIXED_MOW : PaimonRetainedCompactionCohort.ORIGINAL;
            var session = opening.open(source, location,
                    () -> ObjectStoreProviders.openExplicit(location.profile()), groupBudget,
                    PaimonManifestClosure.Budget.maximum(), null, 0, cohort, checkpoint);
            return session.publish(plan, preparation, local, PaimonSharedObjectFileIO.MAX_METADATA_BYTES,
                    PaimonWriteStage.MAX_SPOOL_BYTES, checkpoint);
        } finally {
            Files.deleteIfExists(local);
        }
    }

    @Override
    public boolean supportsWorkerCompaction(SourceCatalogDeclaration declaration, TaskRequest request,
            org.pangrova.protocol.maintenance.CompactionStageCodec.Work work, long spoolLimit) {
        return PaimonWorkerCompactionResources.recognizes(declaration, request, work, spoolLimit, compactionCohort);
    }

    @Override
    public CompactionWorkerResources workerCompactionResources(SourceCatalogDeclaration declaration,
            String tenant, Map<String, String> resolvedCatalog, PaimonCompactionAuthority.WorkerAccess authority,
            Path drafts, long fileLimit, long spoolLimit) {
        return new PaimonWorkerCompactionResources(declaration, tenant, resolvedCatalog, authority, drafts,
                fileLimit, spoolLimit, ObjectStoreProviders::openExplicit, compactionCohort);
    }

    @Override public PaimonInitialSchema initialSchema(ConnectorTableMetadata definition, String tableRoot) {
        if (definition.typedColumns().isEmpty() || !definition.columns().equals(
                definition.typedColumns().stream().map(ConnectorTableMetadata.Column::name).toList())
                || !definition.fileColumns().isEmpty() || !definition.properties().keySet().stream()
                        .allMatch(key -> OPTIONS.contains(key) || MOW_OPTIONS.contains(key))) {
            throw new IllegalArgumentException("Authoritative Paimon supports only ordinary append table declarations");
        }
        var options = new HashMap<>(definition.properties());
        options.putIfAbsent("bucket", "-1");
        options.putIfAbsent("file.format", "parquet");
        if (!"parquet".equals(options.get("file.format"))) {
            throw new IllegalArgumentException("Expected the qualified ordinary Paimon Parquet layout");
        }
        if ("true".equals(options.get("deletion-vectors.enabled"))) {
            options.put(org.apache.paimon.CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR.key(), "false");
        }
        var declaration = new ConnectorTableMetadata(definition.table(), definition.columns(),
                definition.typedColumns(), options);
        var schema = TableSchema.create(0, PaimonSchemaBuilder.buildPaimonSchema(declaration));
        boolean vectors = options.keySet().stream().anyMatch(MOW_OPTIONS::contains);
        if (options.containsKey("changelog-producer")) {
            if (!PaimonFixedPrimaryKeyWriteEffect.managedLookupMor(schema, tableRoot)) {
                throw new IllegalArgumentException("Expected a fixed write-only S3 LOOKUP merge-on-read declaration");
            }
        } else if ((vectors || options.containsKey("write-only"))
                && !PaimonFixedPrimaryKeyWriteEffect.writeOnlyMow(schema)
                && (vectors || !PaimonFixedSequenceCompaction.managed(schema))) {
            throw new IllegalArgumentException("Expected fixed write-only append or primary-key MOW declaration");
        }
        requireIssuedSchema(schema, tableRoot);
        return declaration(schema, tableRoot);
    }

    @Override
    public ConnectorTableMetadata describeUnpublished(PaimonRetainedPublication.Root root, PaimonInitialSchema seed) {
        return PaimonRetainedReadSelection.declaration(root, metadataSchema(root, seed, false));
    }

    @Override public PaimonInitialSchema addUnpublishedBigint(PaimonRetainedPublication.Root root,
            PaimonInitialSchema current, String column) {
        var before = metadataSchema(root, current, false);
        if (before.id() != 0 || !PaimonFixedPrimaryKeyWriteEffect.supportsInsert(before)
                || !"s3".equals(java.net.URI.create(root.scope().tableRoot()).getScheme())
                || !column.matches("[A-Za-z_][A-Za-z0-9_]{0,127}")
                || before.fields().stream().anyMatch(field -> field.name().equalsIgnoreCase(column))) {
            throw new IllegalArgumentException("Expected an unpublished S3 fixed primary-key schema and a new field");
        }
        TableSchema next;
        try {
            next = org.apache.paimon.schema.SchemaManager.generateTableSchema(before,
                    List.of(org.apache.paimon.schema.SchemaChange.addColumn(column,
                            org.apache.paimon.types.DataTypes.BIGINT())),
                    new org.apache.paimon.utils.LazyField<>(() -> false),
                    new org.apache.paimon.utils.LazyField<>(
                            () -> org.apache.paimon.catalog.Identifier.create(root.schema(), root.table())));
        } catch (org.apache.paimon.catalog.Catalog.ColumnAlreadyExistException
                | org.apache.paimon.catalog.Catalog.ColumnNotExistException invalid) {
            throw new IllegalArgumentException("Paimon rejected the new field", invalid);
        }
        int width = before.fields().size();
        if (next.id() != 1 || !next.options().equals(before.options())
                || !next.primaryKeys().equals(before.primaryKeys())
                || !next.partitionKeys().equals(before.partitionKeys())
                || next.fields().size() != width + 1 || !next.fields().subList(0, width).equals(before.fields())
                || !next.fields().get(width).name().equals(column)
                || !next.fields().get(width).type().equals(org.apache.paimon.types.DataTypes.BIGINT())
                || next.fields().get(width).id() <= before.highestFieldId()) {
            throw new IllegalStateException("Paimon successor is not an additive nullable field");
        }
        requireIssuedSchema(next, root.scope().tableRoot());
        return declaration(next, root.scope().tableRoot());
    }

    private static PaimonInitialSchema declaration(TableSchema schema, String tableRoot) {
        // The SDK builder and decoder can iterate options in different orders. Freeze
        // the SDK-reopenable wire once, before enrollment, never rewrite a retained seed.
        String json = JsonSerdeUtil.toJson(TableSchema.fromJson(JsonSerdeUtil.toJson(schema)));
        if (!json.equals(JsonSerdeUtil.toJson(TableSchema.fromJson(json)))) {
            throw new IllegalArgumentException("Paimon SDK declaration does not have stable reopenable bytes");
        }
        String objectUri = new org.apache.paimon.schema.FileSystemSchemaManager(null,
                new org.apache.paimon.fs.Path(tableRoot), "main").toSchemaPath(schema.id()).toString();
        return new PaimonInitialSchema(PaimonTableIdentity.schemaFingerprint(schema), objectUri, json,
                Sha256Digests.sha256Hex(json));
    }

    /** Two bounded roll slots per bucket whenever the complete original inventory permits it. */
    private static int slotsPerBucket(int buckets) {
        int maximum = org.pangrova.protocol.catalog.PaimonFixedIssuedOutputs.MAX_SLOTS;
        if (buckets <= 0 || buckets > maximum) throw new IllegalArgumentException("Invalid fixed bucket count");
        return Math.min(2, maximum / buckets);
    }

    private static int fixedBuckets(TableSchema schema) {
        return new org.apache.paimon.CoreOptions(org.apache.paimon.options.Options.fromMap(schema.options())).bucket();
    }

    private static void requireIssuedSchema(TableSchema schema, String originalUri) {
        if (schema.primaryKeys().isEmpty()) {
            requireInitial(schema);
        } else if (!PaimonFixedPrimaryKeyWriteEffect.supportsIssuedInsert(schema)
                || (PaimonManifestClosure.supportsLookupMor(schema)
                    && !PaimonFixedPrimaryKeyWriteEffect.managedLookupMor(schema, originalUri))) {
            throw new IllegalArgumentException(
                    "Initial Paimon primary-key declaration is outside its fixed SDK cohort");
        }
    }

    private static void requireInitial(TableSchema schema) {
        SchemaValidation.validateTableSchema(schema);
        if (schema.id() != 0 || schema.fields().isEmpty() || !schema.primaryKeys().isEmpty()
                || !"parquet".equals(schema.options().get("file.format"))
                || !qualifiedLayout(schema)
                || !PaimonManifestClosure.ordinarySchema(schema.logicalRowType())) {
            throw new IllegalArgumentException("Initial Paimon declaration is outside the qualified append cohort");
        }
    }

    private static boolean qualifiedLayout(TableSchema schema) {
        var options = new org.apache.paimon.CoreOptions(org.apache.paimon.options.Options.fromMap(schema.options()));
        if (options.bucket() == -1) return !schema.options().containsKey("bucket-key");
        return options.bucket() > 0 && options.bucket() <= PaimonFixedIssuedOutputs.MAX_SLOTS
                && schema.partitionKeys().isEmpty() && schema.primaryKeys().isEmpty()
                && PaimonManifestClosure.ordinaryStorage(options) && PaimonManifestClosure.ordinaryCompaction(options);
    }

    @Override public CatalogObjectMembership.Scope scope(Map<String, String> catalog, String tableRoot) {
        var location = PaimonObjectStoreCatalog.retainedRoute(catalog, tableRoot);
        return new CatalogObjectMembership.Scope(location.revisionScopeSha256(), tableRoot);
    }

    /** Same immutable allocation for a catalog-owned journal and an ordinary connector plan. */
    PaimonOutputTableHandle planAppendHandle(SourceCatalogDeclaration declaration, PaimonAppendSelection selection) {
        return appendHandle(declaration, selection, java.util.UUID.randomUUID(), "INSERT");
    }

    PaimonOutputTableHandle planDeleteHandle(SourceCatalogDeclaration declaration, PaimonAppendSelection selection) {
        return appendHandle(declaration, selection, java.util.UUID.randomUUID(), "DELETE");
    }

    PaimonOutputTableHandle planMergeHandle(SourceCatalogDeclaration declaration, PaimonAppendSelection selection) {
        return appendHandle(declaration, selection, java.util.UUID.randomUUID(), "MERGE");
    }

    private PaimonOutputTableHandle appendHandle(SourceCatalogDeclaration declaration, PaimonAppendSelection selection,
            java.util.UUID allocation, String writeMode) {
        var root = selection.root();
        if (!declaration.deployment().equals(root.deployment())
                || !root.scope().equals(scope(declaration.properties(), root.scope().tableRoot()))) {
            throw new IllegalArgumentException("Paimon output belongs to another deployment or storage scope");
        }
        var schema = TableSchema.fromJson(selection.seed().json());
        requireIssuedSchema(schema, root.scope().tableRoot());
        if (!"INSERT".equals(writeMode) && (selection.snapshot() <= 0
                || !PaimonFixedPrimaryKeyWriteEffect.supportsInsert(schema))) {
            throw new IllegalArgumentException("Expected existing exact fixed-primary-key Paimon mutation");
        }
        var options = new org.apache.paimon.CoreOptions(org.apache.paimon.options.Options.fromMap(schema.options()));
        String suffix = "pg-" + allocation + "-";
        return new PaimonOutputTableHandle(root.schema(), root.table(),
                root.scope().tableRoot(), root.tableUuid().toString(), root.schemaFingerprint(),
                JsonSerdeUtil.toFlatJson(schema.logicalRowType()),
                new PaimonOutputTableHandle.Layout(schema.primaryKeys(),
                        schema.partitionKeys()),
                new PaimonOutputTableHandle.WriteSemantics(Map.of(), writeMode,
                        selection.workerBaseSnapshot(),
                        new PaimonOutputTableHandle.StagedFileNames(allocation,
                                options.dataFilePrefix() + suffix, options.changelogFilePrefix() + suffix),
                        java.util.Optional.empty(), java.util.Optional.of(selection)));
    }

    @Override public byte[] planOutput(SourceCatalogDeclaration declaration, PaimonAppendSelection selection) {
        return outputBinding(declaration, planAppendHandle(declaration, selection)).toByteArray();
    }

    @Override public void requireOriginalOutput(SourceCatalogDeclaration declaration, PaimonAppendSelection selection,
            org.pangrova.protocol.v2.WriteOutputBinding original) {
        if (!original.hasConnector()) throw new IllegalArgumentException("Expected an original SDK append binding");
        var incoming = PaimonWriteLifecycle.boundHandle(original);
        var expected = appendHandle(declaration, selection, incoming.stagedFileNames().allocationId(),
                incoming.writeMode());
        if (!outputBinding(declaration, expected).equals(original)) {
            throw new IllegalStateException("Original Paimon output differs from its catalog or selected parent");
        }
    }

    private static org.pangrova.protocol.v2.WriteOutputBinding outputBinding(
            SourceCatalogDeclaration declaration, PaimonOutputTableHandle handle) {
        var codec = new org.pangrova.connector.paimon.handle.PaimonOutputHandleCodec();
        byte[] payload = codec.serialize(handle);
        var deployment = declaration.deployment();
        var catalog = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                .setCatalogName(deployment.catalog()).setCatalogIncarnationId(deployment.incarnation())
                .setCatalogRevision(deployment.revision()).setConnectorProvider("paimon")
                .setConfigurationFingerprint(org.pangrova.protocol.catalog.CatalogDeploymentFingerprint.checksum(
                        declaration));
        return org.pangrova.protocol.v2.WriteOutputBinding.newBuilder()
                .setConnector(org.pangrova.protocol.v2.ConnectorWriteBinding.newBuilder().setCatalog(catalog)
                        .setOutputHandle(org.pangrova.protocol.v2.SerializedConnectorOutputHandle.newBuilder()
                                .setTypeUrl(codec.typeUrl()).setCodecVersion(codec.codecVersion())
                                .setPayload(com.google.protobuf.ByteString.copyFrom(payload))
                                .setPayloadChecksum(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(payload))
                                .addAllWriteColumnNames(codec.writeColumnNames(handle))))
                .build();
    }

    @Override public void requireSeedOutput(JournalIntent intent, PaimonInitialSchema seed) {
        var schema = TableSchema.fromJson(seed.json());
        requireIssuedSchema(schema, seed.objectUri());
        var handle = PaimonWriteLifecycle.boundHandle(PaimonWriteLifecycle.parseWriteBinding(intent.outputWire()));
        if (!handle.writeMode().equals(intent.writeMode())
                || !handle.authoritativeAppend().orElseThrow().seed().equals(seed)
                || !JsonSerdeUtil.toFlatJson(schema.logicalRowType()).equals(handle.rowTypeJson())
                || !schema.primaryKeys().equals(handle.primaryKeys())
                || !schema.partitionKeys().equals(handle.partitionKeys())
                || handle.nativePhysicalWriteAllocation().isPresent() || !handle.overwritePartition().isEmpty()) {
            throw new IllegalArgumentException("Paimon journal differs from the original ordinary schema plan");
        }
    }

    @Override public boolean requiresSingleIssuedWriter(PaimonInitialSchema seed) {
        var schema = TableSchema.fromJson(seed.json());
        requireIssuedSchema(schema, seed.objectUri());
        return !schema.primaryKeys().isEmpty() || PaimonFixedSequenceCompaction.managed(schema);
    }

    @Override public OriginalSdkWriteAdmission.PaimonAppend allocateWorker(org.pangrova.protocol.v2.TaskRequest request,
            SourceCatalogDeclaration declaration, PaimonAppendSelection selection) {
        var output = request.getExecutionOptions().getWrite().getOutputBinding();
        if (!output.hasConnector()) {
            throw new IllegalArgumentException("Expected an authoritative planned Paimon SDK append");
        }
        var encoded = output.getConnector().getOutputHandle();
        var codec = new org.pangrova.connector.paimon.handle.PaimonOutputHandleCodec();
        var handle = (org.pangrova.connector.paimon.handle.PaimonOutputTableHandle) codec.deserialize(
                encoded.getCodecVersion(), encoded.getPayload().toByteArray());
        if (!selection.equals(handle.authoritativeAppend().orElseThrow())) {
            throw new IllegalArgumentException("Paimon issued Worker differs from its exact planned parent");
        }
        var allocation = PaimonIssuedPageSink.allocate(request, declaration, selection.root(), selection.revision(),
                handle);
        int buckets = fixedBuckets(TableSchema.fromJson(selection.seed().json()));
        if (buckets > 0) {
            var slots = PaimonAppendOutputSlots.fixed(allocation, selection.seed(),
                    slotsPerBucket(buckets), handle.writeMode());
            return new OriginalSdkWriteAdmission.PaimonFixed(slots.fixedOutputs(), selection);
        }
        return new OriginalSdkWriteAdmission.Paimon(allocation, selection);
    }

    @Override public boolean isIssuedWorkerAppend(org.pangrova.protocol.v2.TaskRequest request) {
        var output = request.getExecutionOptions().getWrite().getOutputBinding();
        return output.hasConnector() && "paimon".equals(output.getConnector().getCatalog().getConnectorProvider())
                && PaimonWriteLifecycle.boundHandle(output).authoritativeAppend().isPresent();
    }

    @Override public OriginalSdkWriteAdmission.PaimonAppend reopenWorkerAdmission(
            org.pangrova.protocol.v2.TaskRequest request, SourceCatalogDeclaration declaration) {
        var handle = PaimonWriteLifecycle.boundHandle(request.getExecutionOptions().getWrite().getOutputBinding());
        return allocateWorker(request, declaration, handle.authoritativeAppend().orElseThrow());
    }

    @Override public WorkerAppendResources workerAppendResources(org.pangrova.protocol.v2.TaskRequest request,
            SourceCatalogDeclaration declaration, Map<String, String> resolvedCatalog,
            ConnectorSession session,
            PaimonTaskReadAccess authority, Path drafts, long spoolLimit) {
        var handle = PaimonWriteLifecycle.boundHandle(request.getExecutionOptions().getWrite().getOutputBinding());
        var admission = reopenWorkerAdmission(request, declaration);
        admission.requireOriginal(authority);
        var location = PaimonObjectStoreCatalog.retainedRoute(resolvedCatalog, admission.selection().root().scope()
                .tableRoot());
        PaimonCatalogAppendSession.requireRetainedRoute(admission.selection().root().scope(), location);
        return new WorkerAppendResources(handle,
                new org.pangrova.connector.paimon.handle.PaimonOutputHandleCodec().writeColumnNames(handle),
                new PaimonIssuedWorkerResources(admission, handle, session, authority, location, drafts, spoolLimit));
    }

    @Override public void verifyPlannedAppend(JournalIntent intent, SourceCatalogDeclaration declaration,
            PaimonRetainedPublication.Root root, java.util.UUID revision, long snapshot) {
        var handle = PaimonWriteLifecycle.boundHandle(PaimonWriteLifecycle.parseWriteBinding(intent.outputWire()));
        if (handle.authoritativeAppend().isEmpty()
                || !root.scope().equals(scope(declaration.properties(), root.scope().tableRoot()))) {
            throw new SecurityException("Paimon original plan differs from its immutable catalog route");
        }
        PaimonSnapshotCommitPolicy.verifyPlannedAppend(intent, declaration, root, revision, snapshot);
    }

    @Override public void verifyTarget(JournalIntent intent, PaimonCatalogProposal proposal,
            SourceCatalogDeclaration declaration, long schemaId, String schemaFingerprint,
            java.util.Optional<PaimonAcceptedRequest> originalParent) {
        if (!proposal.scope().equals(scope(declaration.properties(), proposal.scope().tableRoot()))) {
            throw new SecurityException("Paimon publication differs from its immutable catalog route");
        }
        PaimonSnapshotCommitPolicy.verifyJournalTarget(intent, proposal, declaration, schemaId, schemaFingerprint,
                originalParent);
    }

    @Override public void append(PaimonStagedObject.Plan plan, PaimonInitialSchema seed, Iterator<TypedRow> rows,
            PaimonAppendAuthority authority, Map<String, String> resolvedCatalog, Path drafts, Publisher publisher)
            throws Exception {
        var schema = TableSchema.fromJson(seed.json());
        requireInitial(schema);
        if (fixedBuckets(schema) > 0) {
            throw new IllegalArgumentException("Fixed Paimon append requires the exact issued Worker inventory");
        }
        if (!Sha256Digests.equalSha256(seed.fingerprint(), plan.root().schemaFingerprint())
                || !Sha256Digests.equalSha256(seed.fingerprint(), PaimonTableIdentity.schemaFingerprint(schema))) {
            throw new IllegalArgumentException("Paimon initial schema differs from its catalog declaration");
        }
        if (!seed.json().equals(JsonSerdeUtil.toJson(schema))) {
            throw new IllegalArgumentException("Paimon schema decoder did not preserve original SDK bytes");
        }
        var location = PaimonObjectStoreCatalog.retainedRoute(resolvedCatalog, plan.root().scope().tableRoot());
        var converter = new PaimonRowConverter(schema.logicalRowType());
        var names = Set.copyOf(schema.fieldNames());
        Iterator<InternalRow> sdkRows = new Iterator<>() {
            @Override public boolean hasNext() {
                return rows.hasNext();
            }

            @Override public InternalRow next() {
                var row = rows.next();
                if (!names.equals(row.columnNames())) {
                    throw new IllegalArgumentException("Paimon input rows must match the exact table declaration");
                }
                return converter.convert(row);
            }
        };
        PaimonCatalogAppendSession.append(plan, schema, sdkRows, authority, location,
                () -> ObjectStoreProviders.openExplicit(location.profile()),
                drafts, LIMITS, () -> new EmbeddedCommit(plan, publisher));
    }

    @Override public void verifyIssuedAppend(org.pangrova.protocol.catalog.OriginalSdkWriteIssuance winner,
            byte[] receipt, Map<String, String> resolvedCatalog, Runnable checkpoint) throws java.io.IOException {
        PaimonAppendReadback.verify(winner, receipt, resolvedCatalog, checkpoint);
    }

    @Override public void reclaimRejectedIssuedAppend(org.pangrova.protocol.catalog.OriginalSdkWriteIssuance winner,
            byte[] wire, Map<String,String> resolvedCatalog, Runnable checkpoint) throws java.io.IOException {
        var bound=PaimonAppendReadback.inventory(winner,wire);
        if(bound.isEmpty())return;
        var scope=winner.scope();
        var location=PaimonObjectStoreCatalog.retainedRoute(resolvedCatalog,scope.tableRoot());
        PaimonCatalogAppendSession.requireRetainedRoute(scope,location);
        try(var providers=ObjectStoreProviders.openExplicit(location.profile())) {
            var accessor=providers.accessor(location.profile());
            for(var receipt:bound) {
                checkpoint.run();
                if(!winner.uris().contains(receipt.uri()))
                    throw new SecurityException("Rejected object not in original writer allocation");
                location.requireRevisionPath(winner.provider(), receipt.revision());
                var verified=accessor.reclaimRevisionWithEvidence(location,receipt.revision(),receipt.sha256(),checkpoint);
                if(!verified.revision().equals(receipt.revision()) || !verified.checksumSha256().equals(receipt.sha256()))
                    throw new java.io.IOException("Rejected Paimon exact object retirement changed");
            }
        }
        checkpoint.run();
    }

    @Override public void appendIssued(PaimonStagedObject.Plan plan, PaimonInitialSchema seed,
            PaimonAppendAuthority authority, Map<String, String> resolvedCatalog, Path drafts, Publisher publisher)
            throws Exception {
        var schema = TableSchema.fromJson(seed.json());
        requireIssuedSchema(schema, plan.root().scope().tableRoot());
        if (!schema.partitionKeys().isEmpty()
                || !Sha256Digests.equalSha256(seed.fingerprint(), plan.root().schemaFingerprint())
                || !seed.json().equals(JsonSerdeUtil.toJson(schema))) {
            throw new IllegalArgumentException("Issued Paimon append requires its original unpartitioned SDK schema");
        }
        var location = PaimonObjectStoreCatalog.retainedRoute(resolvedCatalog, plan.root().scope().tableRoot());
        if (fixedBuckets(schema) > 0) {
            PaimonCatalogAppendSession.appendIssuedFixed(plan, schema, authority, location,
                    () -> ObjectStoreProviders.openExplicit(location.profile()),
                    drafts, LIMITS, () -> new EmbeddedCommit(plan, publisher));
            return;
        }
        PaimonCatalogAppendSession.appendIssued(plan, schema, authority, location,
                () -> ObjectStoreProviders.openExplicit(location.profile()),
                drafts, LIMITS, () -> new EmbeddedCommit(plan, publisher));
    }

    @Override public boolean retry(PaimonStagedObject.Plan plan, java.util.Optional<PaimonAcceptedRequest> originalParent,
            PaimonAppendAuthority.Preparations authority, Publisher publisher) throws Exception {
        return PaimonCatalogAppendSession.retry(plan, originalParent, authority, LIMITS,
                () -> new EmbeddedCommit(plan, publisher));
    }

    @Override public void read(PaimonAcceptedRequest accepted, Iterator<CatalogObjectMembership.Receipt> members,
            Map<String, String> resolvedCatalog, Consumer<PaimonRetainedPublication> requireOwner,
            Consumer<TypedRow> consumer) throws Exception {
        var publication = accepted.accepted();
        requireOwner.accept(publication);
        var location = PaimonObjectStoreCatalog.retainedRoute(resolvedCatalog, publication.root().scope().tableRoot());
        try (var input = PaimonCatalogAppendSession.openAccepted(accepted, members, location,
                () -> ObjectStoreProviders.openExplicit(location.profile()))) {
            var snapshot = input.loader().load().orElseThrow();
            var bound = PaimonRetainedSchema.open(input.head(), publication.root().schemaFingerprint(), snapshot,
                    input.io(), PaimonManifestClosure.Budget.maximum());
            var fields = bound.schema().logicalRowType().getFields();
            Consumer<org.apache.paimon.data.InternalRow> rows = row -> {
                var result = TypedRow.builder();
                for (int i = 0; i < fields.size(); i++) {
                    var field = fields.get(i);
                    result.put(field.name(), PaimonRowExtractor.getColumnValue(row, i, field.type()));
                }
                consumer.accept(result.build());
            };
            if (qualifiedDynamicHash(bound.schema())) {
                PaimonRetainedMergeScan.readAcceptedDynamicHashRows(accepted, input, snapshot, bound,
                        requireOwner, rows);
            } else if (PaimonRetainedMowScan.supports(bound.schema())) {
                PaimonRetainedMowScan.readAcceptedRows(accepted, input, snapshot, bound, requireOwner, rows);
            } else if (PaimonFixedPrimaryKeyCompaction.supports(bound.schema())) {
                PaimonRetainedMergeScan.readAcceptedRows(accepted, input, snapshot, bound, requireOwner, rows);
            } else {
                PaimonRetainedFileScan.readAcceptedRows(accepted, input, location, snapshot, bound, requireOwner, rows);
            }
        }
    }

    @Override
    public void readLookupChanges(PaimonAcceptedRequest accepted, Iterator<CatalogObjectMembership.Receipt> members,
            Map<String, String> resolvedCatalog, Consumer<PaimonRetainedPublication> requireOwner,
            Consumer<LookupChange> consumer) throws Exception {
        var publication = accepted.accepted();
        var location = PaimonObjectStoreCatalog.retainedRoute(resolvedCatalog, publication.root().scope().tableRoot());
        readLookupChanges(accepted, members, location, () -> ObjectStoreProviders.openExplicit(location.profile()),
                requireOwner, consumer);
    }

    static void readLookupChanges(PaimonAcceptedRequest accepted, Iterator<CatalogObjectMembership.Receipt> members,
            org.pangrova.filesystem.api.object.ObjectLocation location,
            java.util.function.Supplier<org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider> providers,
            Consumer<PaimonRetainedPublication> requireOwner, Consumer<LookupChange> consumer) throws Exception {
        if (accepted.kind() != org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind.COMPACT) {
            throw new IllegalArgumentException("Lookup changelog requires the exact accepted Paimon COMPACT");
        }
        var publication = accepted.accepted();
        Runnable checkpoint = () -> requireOwner.accept(publication);
        checkpoint.run();
        try (var input = PaimonCatalogAppendSession.openOrderedAccepted(
                accepted, members, location, providers, checkpoint)) {
            var snapshot = input.loader().load().orElseThrow();
            var bound = PaimonRetainedSchema.open(input.head(), publication.root().schemaFingerprint(), snapshot,
                    input.io(), PaimonManifestClosure.Budget.maximum());
            var proof = PaimonSnapshotCommitPolicy.lookupChangelogMembership(
                    input.head(), snapshot, bound, input.io(), publication, checkpoint);
            var fields = bound.schema().logicalRowType().getFields();
            PaimonRetainedLookupChangelog.read(bound.table(), snapshot, proof, checkpoint, (ordinal, raw) -> {
                var data = TypedRow.builder();
                for (int i = 0; i < fields.size(); i++) {
                    var field = fields.get(i);
                    data.put(field.name(), PaimonRowExtractor.getColumnValue(raw, i, field.type()));
                }
                var kind = switch (raw.getRowKind()) {
                    case INSERT -> PaimonLookupChangeKind.INSERT;
                    case UPDATE_BEFORE -> PaimonLookupChangeKind.UPDATE_BEFORE;
                    case UPDATE_AFTER -> PaimonLookupChangeKind.UPDATE_AFTER;
                    case DELETE -> PaimonLookupChangeKind.DELETE;
                };
                consumer.accept(new LookupChange(ordinal, kind, data.build()));
            });
        }
    }

    @Override public ConnectorReadSelection metadataSelection(PaimonRetainedPublication publication,
            PaimonInitialSchema seed) {
        return PaimonRetainedReadSelection.fromMetadata(publication,
                metadataSchema(publication.root(), seed, true));
    }

    @Override public ConnectorReadSelection mutationMetadata(PaimonRetainedPublication publication, PaimonInitialSchema seed) {
        var schema = metadataSchema(publication.root(), seed, true);
        if (publication.snapshot() <= 0 || !PaimonFixedPrimaryKeyWriteEffect.supportsInsert(schema)) {
            throw new IllegalArgumentException("The original current Paimon declaration is not a fixed primary-key table");
        }
        return PaimonRetainedReadSelection.forMutation(publication,schema);
    }

    @Override public ConnectorReadSelection emptySelection(org.pangrova.protocol.catalog.PaimonServingCatalog.Initial initial) {
        return PaimonRetainedReadSelection.fromInitial(initial,
                metadataSchema(initial.root(), initial.seed(), false));
    }

    private TableSchema metadataSchema(PaimonRetainedPublication.Root root, PaimonInitialSchema seed,
            boolean acceptedRead) {
        var schema = TableSchema.fromJson(seed.json());
        boolean lookupMaintenance = compactionCohort == PaimonRetainedCompactionCohort.LOOKUP_MOR
                && PaimonManifestClosure.supportsLookupMor(schema);
        if (!acceptedRead
                || (!lookupMaintenance && !qualifiedDynamicHash(schema) && !PaimonRetainedMowScan.supports(schema))) {
            requireIssuedSchema(schema, root.scope().tableRoot());
        }
        String expectedUri = new org.apache.paimon.schema.FileSystemSchemaManager(null,
                new org.apache.paimon.fs.Path(root.scope().tableRoot()), root.branch())
                .toSchemaPath(schema.id()).toString();
        if (root.schemaId() != schema.id() || !root.schemaFingerprint().equals(seed.fingerprint())
                || !seed.fingerprint().equals(PaimonTableIdentity.schemaFingerprint(schema))
                || !seed.objectUri().equals(expectedUri)) {
            throw new IllegalStateException("Paimon accepted metadata differs from its immutable SDK declaration");
        }
        return schema;
    }

    @Override public ConnectorReadSelection inspect(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members, Map<String, String> resolvedCatalog,
            SourceCatalogDeclaration declaration, Consumer<PaimonRetainedPublication> requireOwner,
            Runnable checkpoint, Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws Exception {
        return inspectAppend(accepted, members, resolvedCatalog, declaration, ObjectStoreProviders::openExplicit,
                requireOwner, checkpoint, visitor);
    }

    private static ConnectorReadSelection inspectAppend(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members, Map<String, String> resolvedCatalog,
            SourceCatalogDeclaration declaration,
            java.util.function.Function<StorageProfile, ObjectStoreAccessorProvider> providers,
            Consumer<PaimonRetainedPublication> requireOwner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws Exception {
        checkpoint.run();
        var location = PaimonObjectStoreCatalog.retainedRoute(resolvedCatalog,
                accepted.accepted().root().scope().tableRoot());
        try (var scan = PaimonRetainedFileScan.openOrdered(accepted, members, location,
                () -> providers.apply(location.profile()), requireOwner, checkpoint)) {
            checkpoint.run();
            var selection = scan.readSelection();
            scan.visitNativeCandidates(declaration, checkpoint, visitor);
            checkpoint.run();
            return selection;
        }
    }

    @Override public ConnectorReadSelection inspectPaged(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members,
            java.util.function.Function<String, Optional<CatalogObjectMembership.Receipt>> member,
            Map<String, String> resolvedCatalog, SourceCatalogDeclaration declaration,
            Consumer<PaimonRetainedPublication> requireOwner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws Exception {
        checkpoint.run();
        var location = PaimonObjectStoreCatalog.retainedRoute(resolvedCatalog,
                accepted.accepted().root().scope().tableRoot());
        try (var scan = PaimonRetainedFileScan.openPaged(accepted, members, member, location,
                () -> ObjectStoreProviders.openExplicit(location.profile()), requireOwner, checkpoint)) {
            checkpoint.run();
            var selection = scan.readSelection();
            scan.visitNativeCandidates(declaration, checkpoint, visitor);
            checkpoint.run();
            return selection;
        }
    }

    @Override public ConnectorReadSelection inspectForeground(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members,
            java.util.function.Function<String,Optional<CatalogObjectMembership.Receipt>> member,
            Map<String,String> properties, SourceCatalogDeclaration declaration, PaimonInitialSchema seed,
            java.util.function.Predicate<PaimonOssLogicalReadSource> qualifiedOss,
            Consumer<PaimonRetainedPublication> owner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws Exception {
        if (!PaimonFixedPrimaryKeyCompaction.supports(TableSchema.fromJson(seed.json()))) {
            return inspectPaged(accepted,members,member,properties,declaration,owner,checkpoint,visitor);
        }
        return inspectServing(accepted,members,properties,declaration,seed,ObjectStoreProviders::openExplicit,
                qualifiedOss,owner,checkpoint,visitor);
    }

    /** Ordinary query serving only; protected physical-locator/export inspection remains unchanged. */
    ConnectorReadSelection inspectServing(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members, Map<String, String> resolvedCatalog,
            SourceCatalogDeclaration declaration, PaimonInitialSchema seed,
            java.util.function.Function<StorageProfile, ObjectStoreAccessorProvider> providers,
            java.util.function.Predicate<PaimonOssLogicalReadSource> requireOssLogicalRead,
            Consumer<PaimonRetainedPublication> requireOwner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws Exception {
        var schema = TableSchema.fromJson(seed.json());
        boolean mow = PaimonRetainedMowScan.supports(schema);
        boolean dynamic = qualifiedDynamicHash(schema);
        if (!mow && !dynamic && !PaimonFixedPrimaryKeyCompaction.supports(schema)) {
            return inspectAppend(accepted, members, resolvedCatalog, declaration, providers, requireOwner,
                    checkpoint, visitor);
        }
        var location = PaimonObjectStoreCatalog.retainedRoute(resolvedCatalog,
                accepted.accepted().root().scope().tableRoot());
        var root = accepted.accepted().root();
        boolean qualifiedOss = location.profile().type() == org.pangrova.common.enums.StorageType.OSS
                && requireOssLogicalRead.test(new PaimonOssLogicalReadSource(
                        PaimonRetainedNativeSplit.catalog(root, declaration), root.tenant(),
                        root.scope().tableRoot(),
                        root.scope().namespaceId()));
        if (mow) {
            return PaimonRetainedMowScan.inspect(accepted, members, location,
                    () -> providers.apply(location.profile()), declaration, qualifiedOss,
                    requireOwner, checkpoint, visitor);
        }
        if (dynamic) {
            return PaimonRetainedMergeScan.inspectDynamicHash(accepted, members, location,
                    () -> providers.apply(location.profile()), declaration, qualifiedOss,
                    requireOwner, checkpoint, visitor);
        }
        return PaimonRetainedMergeScan.inspect(accepted, members, location,
                () -> providers.apply(location.profile()), declaration, qualifiedOss,
                requireOwner, checkpoint, visitor);
    }

    private boolean qualifiedDynamicHash(TableSchema schema) {
        return compactionCohort == PaimonRetainedCompactionCohort.DYNAMIC_HASH
                && PaimonManifestClosure.supportsDynamicHash(schema);
    }

    /** Same official typed SDK request as the REST callback, direct to its local owning transaction. */
    private record EmbeddedCommit(PaimonStagedObject.Plan plan, Publisher publisher) implements SnapshotCommit {
        @Override public boolean commit(String baseSnapshotUuid, Snapshot snapshot, String branch,
                List<PartitionStatistics> statistics) {
            var root = plan.root();
            var request = new CommitTableRequest(root.tableUuid().toString(), baseSnapshotUuid, snapshot, statistics);
            return publisher.publish(new PaimonCatalogCommit(root.schema(), root.table(), branch, root.tableUuid(),
                    snapshot.commitUser(), PaimonSnapshotCommitPolicy.requestDigest(request),
                    snapshot.totalRecordCount(), snapshot.deltaRecordCount()));
        }

        @Override public void close() {
            // This borrowed, stateless local callback owns neither the host nor a provider.
        }
    }
}
