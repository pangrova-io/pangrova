package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorMetadataLease;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.execution.WritePolicyObservation;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.MaterializationTaskContract;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.metastore.client.IcebergInputReader.Target;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.StatementAuthorityBinding;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.GeneratedAppend;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.GeneratedHead;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.catalog.IcebergEmptyAppendReceipt;
import org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt;
import org.pangrova.protocol.catalog.IcebergWriteTaskContract;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

/** Each managed writer borrows one exact catalog through its original query owner. */
record MetaManagedInsert(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, Optional<Path> pluginDirectory,
        Optional<IcebergOriginalSdkWriteDeployment> privateRole,
        Optional<PaimonOriginalSdkWriteDeployment> paimonRole,
        java.util.function.Supplier<org.pangrova.coordinator.scheduler.placement.WorkerSelector> workers,
        java.util.function.Supplier<org.pangrova.coordinator.file.importing.StageImportWriteAdmission> stages,
        java.util.function.Supplier<MetaBlobGenesis> blobGenesis, MetaPaimonPrivateCreation privatePaimon, Optional<MetaIcebergNativeMembership> nativeProofReader)
        implements ManagedInsertAuthority {

    MetaManagedInsert(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
            SecretResolver secrets, Optional<Path> pluginDirectory, Optional<IcebergOriginalSdkWriteDeployment> privateRole,
            Optional<PaimonOriginalSdkWriteDeployment> paimonRole,
            java.util.function.Supplier<org.pangrova.coordinator.scheduler.placement.WorkerSelector> workers,
            java.util.function.Supplier<org.pangrova.coordinator.file.importing.StageImportWriteAdmission> stages,
            java.util.function.Supplier<MetaBlobGenesis> blobGenesis,MetaPaimonPrivateCreation privatePaimon) {
        this(catalogs,projection,secrets,pluginDirectory,privateRole,paimonRole,workers,stages,blobGenesis,privatePaimon,Optional.empty());
    }
    MetaManagedInsert(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
            SecretResolver secrets, Optional<Path> pluginDirectory, Optional<IcebergOriginalSdkWriteDeployment> privateRole,
            Optional<PaimonOriginalSdkWriteDeployment> paimonRole,
            java.util.function.Supplier<org.pangrova.coordinator.scheduler.placement.WorkerSelector> workers,
            java.util.function.Supplier<org.pangrova.coordinator.file.importing.StageImportWriteAdmission> stages,
            java.util.function.Supplier<MetaBlobGenesis> blobGenesis) {
        this(catalogs, projection, secrets, pluginDirectory, privateRole, paimonRole, workers, stages, blobGenesis, null);
    }


    record Original(Target target, Input input, SqlSessionAdmission admission, WriteAuthorizationReceipt authorization,
            String writeOutputSha256, String authorizationSha256) {}

    /** A private Worker can recover only its approved metadata parent from the registered task. */
    static IcebergOriginalReadExchange readExchange(CoordinatorTaskTracker tasks, NativeWriteCommitTracker writes) {
        return new IcebergOriginalReadExchange(tasks::getTaskRequest, tasks::getWorkerForTask, request -> {
            var id = request.getAttempt().getQueryOrJobId();
            var selected = accepted(writes, id, writes.peekWriteState(id));
            var allocation = selected.allocation(request);
            var parent = selected.lease().initialBinding();
            var grant = parent.owner().anchor();
            if (!grant.executionId().equals(id) || !allocation.matchesOriginalOwner(
                    grant.ownerId(), grant.ownerIncarnation(), grant.fencingToken())) {
                throw new SecurityException("Changed original Worker write owner");
            }
            return new OriginalSdkWriteAdmission.Iceberg(allocation);
        }, original -> {
            var issued = original.allocation();
            var selected = accepted(writes, issued.executionId(), writes.peekWriteState(issued.executionId()));
            return selected.parent();
        });
    }

    private static Authorized accepted(NativeWriteCommitTracker tracker, String queryId,
            NativeWriteCommitTracker.WriteCommitState state) {
        if (state == null || !(tracker.managedApproval(queryId, state) instanceof Authorized selected)
                || !state.authorizationReceipt().equals(selected.receipt())
                || !"INSERT".equals(state.allocationIntent().sqlWriteMode())
                || state.copyFile() != null || state.cdcSource() != null) {
            throw new SecurityException("Missing original managed INSERT");
        }
        var session = tracker.requireStatementAuthority(queryId, state);
        if (selected.lease().admission != session) throw new SecurityException("Changed managed INSERT admission");
        return selected;
    }

    /** Independently reconstruct from the retained SQL owner and actual SDK handle, not event-provided URIs. */
    static Optional<IcebergIssuedWrite> partitionedOriginal(NativeWriteCommitTracker tracker,TaskRequest task) {
        if (tracker.managedInserts().isEmpty() || task.getTaskKind()!=org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE || task.getSplitsCount()!=0
                || !task.getExecutionOptions().getWrite().hasOutputBinding()
                || !"iceberg".equals(task.getExecutionOptions().getWrite().getOutputBinding()
                        .getConnector().getCatalog().getConnectorProvider())) return Optional.empty();
        var query=task.getAttempt().getQueryOrJobId(); var state=tracker.peekWriteState(query);
        var current=accepted(tracker,query,state);
        if(!current.ordinaryIcebergAppend()) return Optional.empty();
        var physical=current.allocation(task);
        return physical.identityPartitions().isPresent()? Optional.of(physical) : Optional.empty();
    }

    static Original requireOriginal(NativeWriteCommitTracker tracker, String queryId) {
        var state = tracker.peekWriteState(queryId);
        if (!(accepted(tracker, queryId, state) instanceof Selected selected)) {
            throw new SecurityException("Literal INSERT has no authority over a refresh target");
        }
        return new Original(selected.lease().target, selected.current(), selected.lease().foreground(), selected.receipt(),
                Sha256Digests.sha256Hex(state.writeOutputBinding()),
                ManagedInsertAuthority.authorizationSha256(selected.receipt()));
    }

    @Override
    public ConnectorMetadata metadata(QuerySession session, ConnectorSession connector, QualifiedTableName target) {
        return borrow(session, connector, target).metadata();
    }

    @Override
    public RetainedFileSource retainedFileSource(QuerySession session, QualifiedTableName source,
            long version, String field) {
        var owner = session.queryAuthority().orElseThrow();
        if (!session.queryId().equals(owner.queryId()) || owner.isClosed() || version <= 0
                || session.stageImportWrite().isPresent() || session.internalMaterializationExecution()
                || InternalNamespace.isReservedSchema(source.schema()) || InternalNamespace.isReservedTable(source.table())) {
            throw new SecurityException("Retained FILE requires an admitted query and an explicit source version");
        }
        var reader = catalogs.protectedLance().orElseThrow();
        catalogs.requireSourceReference(session.userIdentity(), session.tenantId(),
                source.catalog(), source.schema(), source.table());
        var access = catalogs.read(session.tenantId(), session.userIdentity().principal());
        var catalog = access.catalog(source.catalog()).orElseThrow();
        var descriptor = projection.getCatalogDescriptor(source.catalog()).filter(catalog::matches)
                .filter(reader::supports).orElseThrow();
        // The scalar planning RPC proves the original admission and exact historical manifest.
        // Never resolve through the target write lease, even when both tables share a catalog.
        var acceptance = reader.acceptance(access, owner);
        var decision = reader.ordinary.decision(access, source, version, catalog, owner, acceptance);
        if (!(decision instanceof org.pangrova.metastore.client.LanceScalarRead.Ordinary selected)
                || selected.btree().isPresent() || selected.version() != version) {
            throw new SecurityException("Expected an untransformed original FILE version");
        }
        var id = selected.source();
        var key = new org.pangrova.connector.api.metadata.SourceTableKey(access.tenant(),
                new SchemaTableName(source.schema(), source.table()));
        var hex = java.util.HexFormat.of();
        var declaration = new org.pangrova.connector.api.metadata.SourceTableState(key, id.tableId(), id.datasetUri(),
                id.generation(), 1, 0, 0, hex.parseHex(selected.schemaSha256()), selected.document().toByteArray());
        var snapshot = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(
                descriptor.sourceDeclaration().deployment(), access.tenant(), id.tableId(), id.generation(),
                id.datasetUri(), version, "_pangrova/prepared/" + selected.fingerprint() + ".manifest",
                hex.parseHex(selected.manifest().sha256()), declaration.schemaSha256(),
                selected.manifest().revision().sizeBytes(), "V2", selected.fingerprint(), descriptor.revision(),
                id.exactStorageScopeSha256());
        var selection = MetaLanceCreation.installed(pluginDirectory, format -> {
            var head = format.project(source.catalog(), declaration, version, selected.rows());
            if (head.revision() != selected.headRevision()) throw new SecurityException("FILE revision changed");
            return format.originalFileSelection(source.catalog(), head, snapshot, field);
        });
        projection.requireCurrent(access.tenant(), List.of(catalog));
        access.requireLive();
        var pin = new MetaRetainedFilePin(access, source, snapshot.deployment(), owner, reader, acceptance,
                selected, field, selection);
        return new RetainedFileSource(pin.binding(), snapshot, descriptor);
    }

    @Override
    public Optional<OriginalMediaTarget> originalMediaTarget(QuerySession session, ConnectorSession connector, QualifiedTableName target) {
        if (!(borrow(session, connector, target) instanceof MetaLanceInsert lance)) {
            return Optional.empty();
        }
        return lance.hasOriginalMedia() ? Optional.of(lance.originalMediaTarget(session,connector)) : Optional.empty();
    }

    @Override
    public void bindRetainedFile(QuerySession session, ConnectorSession connector, QualifiedTableName target,
            org.pangrova.protocol.catalog.OriginalRetainedFile file) {
        if (!(borrow(session, connector, target) instanceof MetaLanceInsert lance)) {
            throw new SecurityException("FILE input requires an admitted Lance append");
        }
        lance.bindRetainedFile(session, connector, file);
    }

    @Override
    public void requireGeneratedPreflight(QuerySession session, ConnectorSession connector, QualifiedTableName target,
            org.pangrova.protocol.v2.GeneratedColumnSet definitions,
            org.pangrova.security.api.identity.UserIdentity principal) {
        var lease = borrow(session, connector, target);
        if (!(lease instanceof Lease iceberg) || !principal.principal().equals(connector.getUser())
                || !session.tenantId().equals(principal.attributes().get("tenant_id"))) {
            throw new SecurityException("Missing managed generated INSERT authority");
        }
        var binding = iceberg.generated.orElseThrow(() -> new SecurityException("Missing model binding"));
        var digest = org.pangrova.connector.api.commit.WriteDeclarationSnapshot
                .generatedColumnsDigest(definitions.toByteArray());
        if (!digest.equals(binding.columns().declaration())) {
            throw new SecurityException("Generated INSERT declaration changed before preflight");
        }
        org.pangrova.coordinator.ai.embedding.DurableGeneratedValueBuildService.requireManagedExecutable(
                definitions, principal, workers.get(), binding.models());
    }

    @Override
    public Approval select(QuerySession session, ConnectorSession connector,
            QualifiedTableName target, WritePolicyObservation observation) {
        var lease = borrow(session, connector, target);
        if (lease instanceof RefreshLease refresh) {
            return refresh.select(ManagedInsertAuthority.authorizeRefresh(target, refresh.seed.source(),
                    java.util.Set.copyOf(refresh.fields.values()), observation));
        }
        if (lease instanceof Lease iceberg && iceberg.generated.isPresent()) {
            var selected = iceberg.generated.orElseThrow();
            if (!selected.columns().declaration().equals(observation.declaration().generatedColumnsSha256())) {
                throw new SecurityException("Managed INSERT declaration changed after selection");
            }
            return lease.select(ManagedInsertAuthority.authorize(target, observation, selected.models(),
                    Optional.of(selected.source())));
        }
        if (lease instanceof MetaLanceInsert lance) {
            var retained = lance.selectRetainedInput(observation);
            if (retained.isPresent()) return retained.orElseThrow();
        }
        return lease.select(ManagedInsertAuthority.authorize(target, observation));
    }

    @Override
    public void requirePaimonMutationPreflight(QuerySession session,
            org.pangrova.query.lifecycle.QueryStateMachine state, QualifiedTableName target) {
        requireMutationAdmission(session, target);
        var policy = MetaPaimonMutationPolicy.parse(state, session, target);
        var access = catalogs.managedTableAccess(session.userIdentity(), session.tenantId(),
                target.catalog(), target.schema(), true);
        access.requirePaimonMutation(policy);
        // Resolve the exact active Meta deployment without installing an INSERT lease.
        catalogs.paimon().orElseThrow().target(access, target);
    }

    private static SqlSessionAdmission requireMutationAdmission(QuerySession session, QualifiedTableName target) {
        if (session.internalMaterializationExecution() || session.stageImportWrite().isPresent()
                || session.maintenanceStatementAuthority().isPresent() || InternalNamespace.isReservedSchema(target.schema())
                || InternalNamespace.isReservedTable(target.table())) throw new SecurityException("Invalid foreground Paimon mutation");
        var admission = session.sqlSessionAdmission().orElseThrow();
        var owner = session.queryAuthority().orElseThrow();
        if (owner.isClosed() || !owner.queryId().equals(admission.queryId())
                || !session.queryId().equals(admission.queryId()) || !session.tenantId().equals(admission.tenantId())
                || !admission.foregroundProof().orElseThrow().identity().equals(session.userIdentity())) {
            throw new SecurityException("Paimon mutation session changed");
        }
        return admission;
    }

    @Override
    public Approval selectPaimonMutation(QuerySession session, ConnectorSession connector, QualifiedTableName target,
            String sqlMode, WritePolicyObservation observation) {
        var admission = requireMutationAdmission(session, target);
        var owner = ConnectorMetadataScope.require(connector.getQueryAuthority().orElseThrow());
        if (owner != session.queryAuthority().orElseThrow()
                || !connector.getUser().equals(admission.foregroundProof().orElseThrow().identity().principal())
                || !session.tenantId().equals(connector.getProperties().get("tenant_id"))) {
            throw new SecurityException("Paimon mutation SQL identity changed");
        }
        var access = catalogs.managedTableAccess(session.userIdentity(), session.tenantId(),
                target.catalog(), target.schema(), true);
        var catalog = access.catalog(target.catalog()).orElseThrow();
        projection.requireCurrent(access.tenant(), List.of(catalog));
        var descriptor = projection.getCatalogDescriptor(target.catalog()).filter(catalog::matches)
                .filter(MetaCatalogDeploymentProjection::managedPaimon).orElseThrow();
        var source = catalogs.paimon().orElseThrow().mutation(access, session, target);
        var receipt = source.policy().receipt(sqlMode, observation);
        var held = owner.acquireMetadata(target.catalog(), () -> MetaPaimonInsert.openMutation(
                this, admission, connector, target, descriptor, access, source));
        if (!(held instanceof MetaPaimonInsert lease) || !lease.mutation().filter(source::equals).isPresent()) {
            throw new SecurityException("Changed original Paimon mutation input");
        }
        lease.verify(admission, target);
        return lease.select(receipt);
    }

    static Optional<java.util.function.Function<String, GeneratedAppend>> generatedCommit(
            Approval approval, WriteCommitEntry entry) {
        if (!entry.authorizationReceipt().declaration().hasGeneratedColumns()) return Optional.empty();
        if (!(approval instanceof Selected selected) || selected.lease().generated.isEmpty()
                || !selected.receipt().equals(entry.authorizationReceipt())
                || !entry.queryId().equals(selected.lease().admission.queryId())
                || entry.baseSnapshotId() != selected.snapshotId() || entry.cdcSource() != null) {
            throw new SecurityException("Missing the exact generated INSERT approval");
        }
        return Optional.of(selected.lease()::append);
    }

    private static Selected requireOrdinaryFirst(Approval approval) {
        if (!(approval instanceof Selected selected) || selected.lease().generated.isPresent()
                || !selected.current().snapshot().ordinaryWrite()) {
            throw new SecurityException("Missing original ordinary first-append approval");
        }
        var current = selected.requireCurrent();
        if (!current.current().snapshot().ordinaryWrite()) {
            throw new SecurityException("Ordinary first-append authority changed");
        }
        return current;
    }

    static Optional<MetaOrdinaryIcebergCommit> ordinaryCommit(Approval approval,
            java.util.function.Supplier<CoordinatorMetaCatalogAuthority.Access> current) {
        if (!approval.ordinaryIcebergAppend()) return Optional.empty();
        return Optional.of(requireOrdinaryFirst(approval).lease().ordinaryCommit(approval,current));
    }

    static Optional<MetaPrivateMaterializationNativeProducer> privateNativeCommit(Approval approval,
            java.util.function.Supplier<CoordinatorMetaCatalogAuthority.Access> current) {
        if (!(approval instanceof RefreshSelected selected)) return Optional.empty();
        selected.requireCurrent();
        return Optional.of(selected.lease().privateNativeCommit(selected,current));
    }

    static IcebergOriginalWriteParent ordinaryParent(Approval approval) {
        return requireOrdinaryFirst(approval).parent();
    }

    static Input ordinaryFirstInput(Approval approval) {
        return requireOrdinaryFirst(approval).current();
    }

    static org.pangrova.metastore.client.IcebergNativeMembershipEvidence positiveEvidence(Input input,
            org.pangrova.metastore.client.IcebergInputReader.PositiveParent parent) {
        try {var original= org.pangrova.metastore.client.IcebergNativeMembershipEvidence.fromAuthorizedSnapshot(
                parent.canonicalEvidence(),com.google.protobuf.ByteString.copyFrom(java.util.HexFormat.of().parseHex(parent.membership())),
                parent.sourceScope(),input.table().location(),input.metadata(),input.snapshot().snapshotId());
            if(!parent.fingerprint().equals(original.originalFingerprint()))throw new SecurityException("Changed original PIM1 owner");
            return original;}
        catch(java.io.IOException e){throw new SecurityException("Invalid selected positive SDK parent",e);}
    }

    static MetaIcebergOriginals requireStaging(Approval approval, String execution, String tableUuid) {
        if (!(approval instanceof Authorized selected) || !selected.lease().admission.queryId().equals(execution)
                || !selected.tableUuid().equals(tableUuid)) {
            throw new SecurityException("Rejected output does not belong to its original INSERT");
        }
        return selected.lease().originals();
    }

    sealed interface StatementLease extends ConnectorMetadataLease permits Writer, MetaPaimonInsert, MetaLanceInsert {
        void verify(SqlSessionAdmission session, QualifiedTableName table);

        default void verify(StatementAuthorityBinding binding, QualifiedTableName table) {
            verify(requireForeground(binding), table);
        }
        Approval select(WriteAuthorizationReceipt receipt);
    }

    private StatementLease borrow(QuerySession session, ConnectorSession connector, QualifiedTableName name) {
        var owner = ConnectorMetadataScope.require(connector.getQueryAuthority().orElseThrow());
        if (owner.isClosed() || !session.queryId().equals(owner.queryId())
                || session.internalMaterializationExecution() || session.userIdentity() == null
                || !session.userIdentity().principal().equals(connector.getUser())
                || !session.tenantId().equals(connector.getProperties().get("tenant_id"))) {
            throw new SecurityException("Managed INSERT lost its authenticated parent");
        }
        if (session.stageImportWrite().isPresent() || session.retainedFileAuthority().isPresent()) {
            var file = session.retainedFileAuthority();
            if (file.isPresent()) {
                if (session.queryAuthority().orElseThrow() != owner
                        || !(file.orElseThrow() instanceof MetaRetainedFileAdmission original)) {
                    throw new SecurityException("Unrecognized FILE query authority");
                }
                original.requireWriter(session, name);
            } else if (session.sqlSessionAdmission().isPresent()
                    || !session.stageImportWrite().orElseThrow().equals(stages.get().requireCurrent(session))) {
                throw new SecurityException("Stage INSERT has no authorized original permit");
            }
            var writer = owner.acquireMetadata(name.catalog(), () -> {
                var access = catalogs.insertAccess(session.userIdentity(), session.tenantId(),
                        name.catalog(), name.schema());
                var catalog = access.catalog(name.catalog()).orElseThrow();
                var descriptor = projection.getCatalogDescriptor(name.catalog()).filter(catalog::matches).orElseThrow();
                if (!"lance".equals(descriptor.provider()) || InternalNamespace.isReservedSchema(name.schema())
                        || InternalNamespace.isReservedTable(name.table())) {
                    throw new SecurityException("Private target requires a managed Lance deployment");
                }
                return MetaLanceInsert.open(this, session, connector, name, descriptor, access);
            });
            if (!(writer instanceof MetaLanceInsert lease)) throw new SecurityException("Private INSERT lease changed");
            if (file.isPresent()) lease.verifyFile(session, name);
            else lease.verifyStage(session, name);
            return lease;
        }
        var admission = session.originalStatementAuthority().orElseThrow();
        if (!session.queryId().equals(admission.queryId())) throw new SecurityException("Changed SQL creator");
        var selected = owner.acquireMetadata(name.catalog(), () -> open(session, admission, connector, name));
        if (!(selected instanceof StatementLease lease)) {
            throw new SecurityException("Managed INSERT lease changed");
        }
        lease.verify(admission, name);
        return lease;
    }

    private StatementLease open(QuerySession session, StatementAuthorityBinding admission, ConnectorSession connector,
            QualifiedTableName name) {
        if (admission instanceof SqlSessionAdmission foreground && privatePaimon != null) {
            var enrolled = privatePaimon.writer(foreground);
            if (enrolled.isPresent()) {
                var original = enrolled.orElseThrow();
                original.requireWriter(foreground, name);
                var access = catalogs.read(foreground.foregroundProof().orElseThrow().identity());
                var descriptor = projection.getCatalogDescriptor(name.catalog()).orElseThrow();
                projection.requirePrivatePaimonNamespace(access.tenant(), descriptor);
                return MetaPaimonInsert.open(this, foreground, connector, name, descriptor, access, original);
            }
        }
        var access = authorize(admission, name);
        var catalog = access.catalog(name.catalog()).orElseThrow();
        projection.requireCurrent(access.tenant(), List.of(catalog));
        var descriptor = projection.getCatalogDescriptor(name.catalog()).filter(catalog::matches).orElseThrow();
        var refresh = admission instanceof MetaScheduledMaterializationRun run
                ? Optional.of(run.refresh())
                : CoordinatorMetaSqlSessionAdmission.refresh(requireForeground(admission));
        if (refresh.isEmpty() && (InternalNamespace.isReservedSchema(name.schema())
                || InternalNamespace.isReservedTable(name.table()))) {
            throw new SecurityException("Missing refresh authority for private table");
        }
        if (refresh.isEmpty() && "lance".equals(descriptor.provider())
                && MetaCatalogDeploymentProjection.supportsNameListing(descriptor)) {
            return MetaLanceInsert.open(this, session, connector, name, descriptor, access);
        }
        if (refresh.isEmpty() && MetaCatalogDeploymentProjection.managedPaimon(descriptor)) {
            return MetaPaimonInsert.open(this, requireForeground(admission), connector, name, descriptor, access);
        }
        if (!MetaCatalogDeploymentProjection.managedIceberg(descriptor)) {
            throw new SecurityException("Unsupported managed INSERT deployment");
        }
        privateRole.ifPresent(role -> role.requireQualified(descriptor, access.tenant()));
        var target = new Target(access.tenant(), connector.getUser(), access.revision(),
                catalog.name(), catalog.incarnationId(), catalog.revision(), name.schema(), name.table());
        if (refresh.isPresent()) {
            var seed = MetaRefreshSeed.select(refresh.orElseThrow(), target);
            var fields = seed.fields(descriptor.properties(), secrets, access);
            return openConnector(access, descriptor, (handle, factory) -> new RefreshLease(admission, name, seed,
                    fields, connector, handle, handle.getMetadata(connector), factory));
        }
        var data = access.runtime().managedIcebergCatalogAuthority().inputs().writeParent(target, Optional.empty(),
                Optional.empty(), access.deadline(), access.workflow());
        if (!(data instanceof Input input) || input.writeProof().isEmpty()
                || input.rowFilter().isPresent() || input.columns().isEmpty()
                || input.columns().stream().anyMatch(column -> !column.readable() || column.requiresMask())) {
            throw new SecurityException("Managed INSERT requires the exact unrestricted input");
        }
        if (input.snapshot().ordinaryWrite()) {
            var role=privateRole.orElseThrow(() -> new SecurityException("First APPEND requires the original qualified Iceberg writer"));
            role.requireQualified(descriptor,access.tenant());
            role.requireDrafts();
        }
        var binding = MetaIcebergOriginals.open(descriptor.properties(), secrets, access, input);
        var fields = input.columns().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                IcebergInputReader.Column::id, IcebergInputReader.Column::name));
        var decoder = MetaIcebergOriginals.decoder();
        var parent = binding.primary();
        var schemaTable = new org.pangrova.connector.api.metadata.table.SchemaTableName(name.schema(), name.table());
        long sequence;
        java.util.Map<String, String> properties;
        if (input.snapshot().snapshotId() == -1) {
            var seed = decoder.publication(input.uuid(), input.table().location(), parent, Optional.empty());
            if (!seed.fields().equals(fields)) throw new SecurityException("Changed generated field roster");
            sequence = seed.sequence();
            properties = seed.properties();
        } else {
            var selection = decoder.bind(schemaTable, input.uuid(), input.table().location(),
                    input.snapshot().snapshotId(), fields, parent);
            sequence = decoder.snapshotSequence(selection);
            properties = selection.declaration().requireExactDeclaration().properties();
        }
        var generated = input.snapshot().writePolicy().filter(ignored -> !input.snapshot().ordinaryWrite()).map(ignored ->
                MetaGeneratedWrite.bind(properties, access, connector.getUser(), parent, name, input));
        return openConnector(access, descriptor, (handle, factory) -> new Lease(requireForeground(admission), name, target,
                input, sequence, generated, handle, handle.getMetadata(connector), factory));
    }

    <T> T openConnector(CoordinatorMetaCatalogAuthority.Access access, CatalogDescriptor descriptor,
            java.util.function.BiFunction<ConnectorCatalogHandle, PluginConnectorHandleFactory, T> open) {
        access.requireLive();
        var factory = new PluginConnectorHandleFactory(getClass().getClassLoader(), secrets,
                ignored -> Optional.empty(), ignored -> Optional.empty(), pluginDirectory,
                ignored -> Optional.empty(), ignored -> Optional.empty(), ignored -> Optional.empty(),
                ignored -> MetaCatalogDeploymentProjection.managedIceberg(descriptor)
                        ? Optional.of(new CoordinatorMetaIcebergCatalogAuthority(access.runtime(), descriptor))
                        : Optional.empty());
        ConnectorCatalogHandle handle = null;
        try {
            handle = (ConnectorCatalogHandle) factory.create(descriptor);
            return open.apply(handle, factory);
        } catch (RuntimeException | Error failure) {
            try {
                if (handle != null) handle.shutdown();
                factory.shutdown();
            } catch (RuntimeException close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    CoordinatorMetaCatalogAuthority.Access authorize(SqlSessionAdmission admission, QualifiedTableName name) {
        var user = admission.foregroundProof().orElseThrow().identity();
        var binding = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
        if (!binding.subject().principal().equals(user.principal())
                || !binding.owner().anchor().executionId().equals(admission.queryId())
                || !binding.subject().tenant().equals(admission.state().owner().tenantId())) {
            throw new SecurityException("Managed INSERT lacks its original session authority");
        }
        return catalogs.insertAccess(user, binding.subject().tenant(), name.catalog(), name.schema());
    }

    private static SqlSessionAdmission requireForeground(StatementAuthorityBinding binding) {
        if (!(binding instanceof SqlSessionAdmission session)) throw new SecurityException("Expected original foreground SQL");
        return session;
    }

    private CoordinatorMetaCatalogAuthority.Access authorize(StatementAuthorityBinding admission, QualifiedTableName name) {
        if (admission instanceof SqlSessionAdmission session) return authorize(session, name);
        if (!(admission instanceof MetaScheduledMaterializationRun run)) {
            throw new SecurityException("Unknown materialization statement authority");
        }
        run.requireHolder();
        if (!run.binding().owner().anchor().executionId().equals(run.queryId())) {
            throw new SecurityException("Scheduled refresh writer changed its original grant");
        }
        return catalogs.insertAccess(run.user(), run.tenantId(), name.catalog(), name.schema());
    }

    private abstract sealed class Writer implements StatementLease permits Lease, RefreshLease {
        final StatementAuthorityBinding admission;
        final QualifiedTableName name;
        final Target target;
        final ConnectorCatalogHandle handle;
        final ConnectorMetadata metadata;
        final PluginConnectorHandleFactory factory;
        private boolean closed;
        private boolean connectorClosed;

        Writer(StatementAuthorityBinding admission, QualifiedTableName name, Target target, ConnectorCatalogHandle handle,
                ConnectorMetadata metadata, PluginConnectorHandleFactory factory) {
            this.admission = admission;
            this.name = name;
            this.target = target;
            this.handle = handle;
            this.metadata = metadata;
            this.factory = factory;
        }

        @Override public void verify(SqlSessionAdmission session, QualifiedTableName table) {
            verify((StatementAuthorityBinding) session, table);
        }

        @Override public void verify(StatementAuthorityBinding session, QualifiedTableName table) {
            if (session != admission || !table.equals(name)) {
                throw new SecurityException("Managed INSERT lease changed");
            }
            revalidate();
        }

        final SqlSessionAdmission foreground() { return requireForeground(admission); }

        final MetaQueryJournalPublisher.InitialQueryEvent initialBinding() {
            return admission instanceof MetaScheduledMaterializationRun run ? run.binding()
                    : CoordinatorMetaSqlSessionAdmission.initialQueryEvent(foreground());
        }

        abstract void revalidate();
        abstract MetaIcebergOriginals originals();

        CoordinatorMetaCatalogAuthority.Access currentAccess() {
            var access = authorize(admission, name);
            var catalog = access.catalog(name.catalog()).orElseThrow();
            projection.requireCurrent(access.tenant(), List.of(catalog));
            if (access.revision() != target.authorizationRevision() || !catalog.matches(handle.getDescriptor())) {
                throw new SecurityException("Managed INSERT authorization changed");
            }
            privateRole.ifPresent(role -> role.requireQualified(handle.getDescriptor(), access.tenant()));
            if (!target.incarnation().equals(catalog.incarnationId())
                    || target.catalogRevision() != catalog.revision()) {
                throw new SecurityException("Managed INSERT deployment changed");
            }
            return access;
        }

        void requireReceiptSize(long bytes) {
            if (privateRole.isPresent() && bytes > privateRole.orElseThrow().spoolLimit()) {
                throw new SecurityException("Worker exceeded the qualified Iceberg output bound");
            }
        }

        @Override public ConnectorMetadata metadata() { return metadata; }

        @Override
        public synchronized void release() {
            if (closed) return;
            if (!connectorClosed) {
                handle.shutdown();
                connectorClosed = true;
            }
            factory.shutdown();
            closed = true;
        }
    }

    private final class Lease extends Writer {
        MetaOrdinaryIcebergCommit ordinaryCommit(Approval approval, java.util.function.Supplier<CoordinatorMetaCatalogAuthority.Access> current) {
            var role = privateRole.orElseThrow(() -> new SecurityException("No qualified original Iceberg writer"));
            var descriptor = handle.getDescriptor();
            var resolved = new java.util.HashMap<String,String>();
            descriptor.providerProperties().forEach((k,v)->resolved.put(k,
                    org.pangrova.security.secret.resolution.SecretTemplates.resolve(secrets,v,target.tenant())));
            org.pangrova.protocol.catalog.CatalogStorageRoutingContract.validateResolved(
                    descriptor.provider(),descriptor.properties(),resolved);
            return new MetaOrdinaryIcebergCommit(approval,descriptor,factory,role,java.util.Map.copyOf(resolved),current,nativeProofReader);
        }
        private final Input input;
        private final long sequence;
        private final Optional<MetaGeneratedWrite> generated;

        Lease(SqlSessionAdmission admission, QualifiedTableName name, Target target, Input input, long sequence,
                Optional<MetaGeneratedWrite> generated,
                ConnectorCatalogHandle handle, ConnectorMetadata metadata, PluginConnectorHandleFactory factory) {
            super(admission, name, target, handle, metadata, factory);
            this.input = input;
            this.sequence = sequence;
            this.generated = generated;
        }

        @Override void revalidate() { requireCurrent(); }

        @Override public Approval select(WriteAuthorizationReceipt receipt) {
            return new Selected(this, receipt, input);
        }

        Input requireCurrent() {
            var access = currentAccess();
            var found = access.runtime().managedIcebergCatalogAuthority().inputs().writeParent(target,
                    Optional.of(input.uuid()), Optional.of(input.snapshot()),
                    access.deadline(), access.workflow());
            var current = sameInput(input, found);
            access.requireLive();
            return current;
        }

        GeneratedAppend append(String uri) {
            var current = requireCurrent();
            var access = authorize(admission, name);
            var descriptor = handle.getDescriptor();
            if (access.revision() != target.authorizationRevision()
                    || !access.catalog(name.catalog()).orElseThrow().matches(descriptor)) {
                throw new SecurityException("Generated INSERT deployment changed");
            }
            var captured = MetaIcebergOriginals.capture(descriptor.properties(), secrets, access,
                    current.table().location(), uri);
            var next = MetaIcebergOriginals.decoder().publication(current.uuid(), current.table().location(),
                    captured, Optional.of(generated.orElseThrow().parent()));
            access.requireLive();
            return new GeneratedAppend(current.snapshot().headSha256(), current.snapshot().writePolicy().orElseThrow(),
                    new GeneratedHead(generated.orElseThrow().columns(), captured.receipt().revision(),
                            captured.receipt().sha256(), next.snapshot(), next.sequence()));
        }

        @Override MetaIcebergOriginals originals() {
            var selected = requireCurrent();
            var access = currentAccess();
            return MetaIcebergOriginals.open(handle.getDescriptor().properties(), secrets, access, selected);
        }
    }

    /** Only the exact original lease can expose a declaration to the INSERT planner. */
    final class RefreshLease extends Writer {
        private final MetaRefreshSeed seed;
        private final java.util.Map<Integer, String> fields;
        private final ConnectorSession connector;

        private RefreshLease(StatementAuthorityBinding admission, QualifiedTableName name, MetaRefreshSeed seed,
                java.util.Map<Integer, String> fields, ConnectorSession connector, ConnectorCatalogHandle handle,
                ConnectorMetadata metadata, PluginConnectorHandleFactory factory) {
            super(admission, name, seed.target(), handle, metadata, factory);
            this.seed = seed;
            this.fields = fields;
            this.connector = connector;
        }

        void requirePlanning(ConnectorSession session, CatalogSnapshot catalog,
                CoordinatorMetaCatalogAuthority.Access access) {
            var owner = connector.getQueryAuthority().orElseThrow();
            if (session.getQueryAuthority().orElseThrow() != owner || owner.isClosed()
                    || !owner.queryId().equals(admission.queryId())
                    || !target.principal().equals(session.getUser()) || !target.tenant().equals(access.tenant())
                    || target.authorizationRevision() != access.revision()
                    || !catalog.matches(handle.getDescriptor())) {
                throw new SecurityException("Refresh planning authority changed");
            }
            seed.requireCurrent(access);
        }

        ConnectorTableMetadata declaration(ConnectorSession session, QualifiedTableName table,
                CatalogSnapshot catalog, CoordinatorMetaCatalogAuthority.Access access) {
            if (!name.equals(table)) throw new SecurityException("Refresh target changed");
            requirePlanning(session, catalog, access);
            var result = metadata.describeNamedTable(connector, new SchemaTableName(name.schema(), name.table()))
                    .orElseThrow(() -> new SecurityException("Missing private refresh declaration"));
            seed.requireDeclaration(result, fields);
            return result;
        }

        MetaPrivateMaterializationNativeProducer privateNativeCommit(RefreshSelected selected,
                java.util.function.Supplier<CoordinatorMetaCatalogAuthority.Access> current) {
            var role=privateRole.orElseThrow(()->new SecurityException("No qualified original private SDK writer"));
            var descriptor=handle.getDescriptor();role.requireQualified(descriptor,target.tenant());role.requireDrafts();
            var resolved=new java.util.HashMap<String,String>();
            descriptor.providerProperties().forEach((k,v)->resolved.put(k,
                    org.pangrova.security.secret.resolution.SecretTemplates.resolve(secrets,v,target.tenant())));
            org.pangrova.protocol.catalog.CatalogStorageRoutingContract.validateResolved(descriptor.provider(),descriptor.properties(),resolved);
            return new MetaPrivateMaterializationNativeProducer(selected,seed.intent(),current,descriptor,factory,role,java.util.Map.copyOf(resolved));
        }

        @Override void revalidate() {
            seed.requireCurrent(currentAccess());
        }

        @Override public Approval select(WriteAuthorizationReceipt receipt) {
            return new RefreshSelected(this, receipt);
        }

        @Override MetaIcebergOriginals originals() {
            var access = currentAccess();
            seed.requireCurrent(access);
            return seed.originals(handle.getDescriptor().properties(), secrets, access);
        }
    }

    /** Only the expiry may change when revalidating the selected input. */
    static Input sameInput(Input original, IcebergInputReader.Result observation) {
        if (!(observation instanceof Input current) || !original.uuid().equals(current.uuid())
                || !original.snapshot().equals(current.snapshot()) || !original.table().equals(current.table())
                || !original.columns().equals(current.columns()) || current.rowFilter().isPresent()
                || !original.metadata().equals(current.metadata())
                || !original.metadataSha256().equals(current.metadataSha256())
                || !original.membershipSha256().equals(current.membershipSha256())
                || !original.signedRosterSha256().equals(current.signedRosterSha256())
                || !original.members().equals(current.members())) {
            throw new SecurityException("Managed INSERT table changed");
        }
        return current;
    }

    private sealed interface Authorized extends Approval permits Selected, RefreshSelected {
        Writer lease();
        IcebergOriginalWriteParent parent();

        @Override default ConnectorCatalogHandle catalog() { return lease().handle; }
        @Override default ConnectorMetadata metadata() { return lease().metadata; }

        default IcebergIssuedWrite allocation(TaskRequest request) {
            // The tracker owns the original request. Its detached approval was signed and sent after registration.
            if (this instanceof RefreshSelected) {
                MaterializationTaskContract.requirePrivateShape(request);
            }
            else IcebergWriteTaskContract.prefix(request);
            var seal = org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(request);
            var target = lease().target;
            var original = parent();
            var output = request.getExecutionOptions().getWrite().getOutputBinding().getConnector();
            var handle = output.getOutputHandle().getPayloadChecksum().getDigest();
            if (!request.getSecurity().getTenantId().equals(target.tenant())
                    || !output.getCatalog().equals(CatalogExecutionBindingFactory.from(catalog().getDescriptor()))) {
                throw new SecurityException("INSERT task differs from the selected tenant or catalog");
            }
            var allocated = new IcebergIssuedWrite(seal,
                    new org.pangrova.connector.api.metadata.SourceCatalogDeployment(target.catalog(),
                            target.incarnation(), target.catalogRevision()),
                    target.tenant(), target.schema(), target.table(), original.identity().tableUuid(), snapshotId(),
                    original.metadata().revision().provider(), new CatalogObjectMembership.Scope(
                            original.metadata().revision().scopeSha256(), original.identity().tableRoot()),
                    java.util.HexFormat.of().formatHex(handle.toByteArray()));
            if (!(this instanceof Selected selected) || !selected.ordinaryIcebergAppend()) return allocated;
            try (var service=lease().factory.acquireService(catalog().getDescriptor().provider(),
                    org.pangrova.protocol.catalog.IcebergOriginalSdkWriteFormat.class).orElseThrow()) {
                return service.call(sdk -> sdk.managedIdentityAppend(request)).map(allocated::withIdentityPartitions)
                        .orElse(allocated);
            }
        }

        @Override default void requireIssuedReceipt(TaskRequest request, byte[] bytes) {
            var allocation = allocation(request);
            if (allocation.identityPartitions().isPresent()) {
                var outcome = org.pangrova.protocol.catalog.IcebergPartitionAppendReceipt.decode(bytes);
                outcome.requireAllocation(allocation);
                lease().requireReceiptSize(outcome.objects().stream().mapToLong(o -> o.revision().sizeBytes())
                        .reduce(0L,Math::addExact));
                return;
            }
            if (IcebergEmptyAppendReceipt.isEnvelope(bytes)) {
                var empty = IcebergEmptyAppendReceipt.decode(bytes);
                empty.requireOperation(IcebergPublicationOperation.APPEND);
                empty.requireAllocation(allocation);
                return;
            }
            var evidence = IcebergWorkerWriteReceipt.decode(bytes);
            evidence.requireOperation(IcebergPublicationOperation.APPEND);
            evidence.requireAllocation(allocation);
            lease().requireReceiptSize(evidence.object().revision().sizeBytes());
        }
    }

    record RefreshSelected(RefreshLease lease, WriteAuthorizationReceipt receipt) implements Authorized {
        @Override public boolean privateMaterializationNative() { return true; }
        @Override public Optional<StatementAuthorityBinding> maintenanceStatementAuthority() {
            return lease.admission instanceof MetaScheduledMaterializationRun run ? Optional.of(run) : Optional.empty();
        }

        @Override public long snapshotId() { return -1; }
        @Override public String tableUuid() { return lease.seed.head().tableUuid(); }
        @Override public IcebergOriginalWriteParent parent() { return lease.seed.parent(); }

        @Override public RefreshSelected requireCurrent() {
            lease.revalidate();
            return this;
        }
    }

    private record Selected(Lease lease, WriteAuthorizationReceipt receipt, Input current) implements Authorized {
        @Override public boolean ordinaryIcebergAppend() { return lease.generated.isEmpty() && current.snapshot().ordinaryWrite(); }
        @Override public Optional<org.pangrova.execution.authority.OriginalSdkWritePlan> partitionedAppendPlan(
                org.pangrova.execution.api.ownership.ExecutionAnchor owner,String tenant,byte[] output) {
            if(!ordinaryIcebergAppend()) return Optional.empty();
            try(var sdk=lease.factory.acquireService(catalog().getDescriptor().provider(),
                    org.pangrova.protocol.catalog.IcebergOriginalSdkWriteFormat.class).orElseThrow()) {
                var wire=org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(output);
                if(!wire.hasConnector() || !sdk.call(format -> format.requiresIdentityPartitionInventory(
                        wire.getConnector().getOutputHandle()))) return Optional.empty();
                if(owner==null || !tenant.equals(lease.target.tenant())) throw new SecurityException("Lost partitioned writer owner");
                CoordinatorReadTaskApproval.approvalExpiry(lease.initialBinding().owner().anchor(),owner,owner.expiresAt());
                return Optional.of(new org.pangrova.execution.authority.OriginalSdkWritePlan(owner,tenant,wire.toByteString(),
                        task -> {
                            var allocated=requireCurrent().allocation(task);
                            if(allocated.identityPartitions().isEmpty()) throw new SecurityException("Missing partition inventory");
                            return new org.pangrova.protocol.catalog.OriginalSdkWriteAdmission.Iceberg(allocated);
                        },true));
            }catch(com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new IllegalArgumentException("Malformed partitioned output",malformed);
            }
        }
        @Override public long snapshotId() { return lease.input.snapshot().snapshotId(); }
        @Override public String tableUuid() { return lease.input.uuid().toString(); }

        @Override public IcebergOriginalWriteParent parent() {
            var input = current;
            var identity = new IcebergOriginalWriteParent.Identity(input.uuid(), input.table().location(),
                    input.table().metadataLocation(), input.snapshot().snapshotId(), lease.sequence,
                    input.snapshot().positiveParent().map(v -> positiveEvidence(input,v).originalMembershipDigest()).orElseGet(()->input.writeProof().orElseThrow()));
            var metadata = new CatalogObjectMembership.ExactReceipt(identity.metadataUri(),
                    input.metadata(), input.metadataSha256());
            return new IcebergOriginalWriteParent(identity, metadata);
        }

        @Override public Selected requireCurrent() {
            return new Selected(lease, receipt, lease.requireCurrent());
        }
    }
}
