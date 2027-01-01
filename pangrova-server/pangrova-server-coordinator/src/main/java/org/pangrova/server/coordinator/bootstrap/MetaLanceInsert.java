package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.Approval;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.LanceDeclarationClient.Observed;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceDeclarationFormat;
import org.pangrova.protocol.catalog.LanceOrdinaryTerminalWinners;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.StageImportWritePermit;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;

import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

/** One exact physical dataset and one authorized statement. A Stage child never borrows SQL session privileges. */
final class MetaLanceInsert implements MetaManagedInsert.StatementLease {
    private final Target target;
    private final Observed parent;
    private final SourceTableState source;
    private final PluginConnectorHandleFactory factory;
    private final ConnectorCatalogHandle catalog;
    private final ConnectorMetadata metadata;
    private final boolean blobGenesis;
    private record Election(TaskRequest task, ByteString fragment) {}

    private final java.util.concurrent.ConcurrentMap<String, Election> winners =
            new java.util.concurrent.ConcurrentHashMap<>();
    private final MetaBlobSourceElection sourceElection = new MetaBlobSourceElection();
    private org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput retainedInput;
    private org.pangrova.protocol.catalog.OriginalRetainedFile retainedFile;
    private volatile boolean released;

    private MetaLanceInsert(Target target, Observed parent, SourceTableState source,
            PluginConnectorHandleFactory factory, ConnectorCatalogHandle catalog, ConnectorMetadata metadata, boolean blobGenesis) {
        this.target = target;
        this.parent = parent;
        this.source = source;
        this.factory = factory;
        this.catalog = catalog;
        this.metadata = metadata;
        this.blobGenesis = blobGenesis;
    }

    private record Target(MetaManagedInsert authority, QuerySession query, ConnectorSession session,
                          QualifiedTableName table, CatalogDescriptor descriptor, long revision) {
        void requireSession(ConnectorSession current) {
            var scope = ConnectorMetadataScope.require(current.getQueryAuthority().orElseThrow());
            if (scope != session.getQueryAuthority().orElseThrow() || scope.isClosed()
                    || !scope.queryId().equals(query.queryId())
                    || !current.getUser().equals(query.userIdentity().principal())
                    || !query.tenantId().equals(current.getProperties().get("tenant_id"))) {
                throw new SecurityException("Lance writer has lost its execution owner");
            }
        }

        Observed read(Access access) {
            requireSession(session);
            if (!query.tenantId().equals(access.tenant()) || revision != access.revision()) {
                throw new SecurityException("Lance authorization changed");
            }
            var row = MetaNativeDatasetAuthorities.lanceHead(access, authority.projection(), descriptor,
                    table, session.getUser());
            // A by-name lookup has no request UUID. Verify the physical identity before
            // passing it to a write grant, even when the logical name has moved back.
            if (!row.uuid().equals(LanceDeclarationClient.originalPhysicalUuid(query.tenantId(),
                    descriptor.name(), descriptor.incarnationId(), row.physicalId(), row.generation()))) {
                throw new SecurityException("Lance INSERT physical table identity changed");
            }
            if (row.nameBinding().isPresent() && (query.sqlSessionAdmission().isEmpty()
                    || query.stageImportWrite().isPresent() || query.retainedFileAuthority().isPresent()
                    || row.blobParent().isPresent() || !row.uri().startsWith("s3://")
                    || !row.nameBinding().orElseThrow().currentTable().equals(table.table())
                    || !access.canSelectAllTables(table.catalog(), table.schema()))) {
                throw new SecurityException("Renamed Lance INSERT requires current ordinary SQL authority");
            }
            query.stageImportWrite().ifPresent(permit -> requireStage(permit, row));
            access.requireLive();
            return row;
        }

        void requireStage(StageImportWritePermit permit, Observed row) {
            if (query.sqlSessionAdmission().isPresent() || !query.queryId().equals(permit.childExecutionId())
                    || !permit.tableId().equals(row.uuid().toString())
                    || !permit.physicalTableId().equals(row.physicalId()) || permit.baseVersion() != row.version()
                    || !permit.catalog().equals(table.catalog()) || !permit.table().equals(table.table())
                    || !permit.schema().equals(table.schema()) || permit.catalogRevision() != descriptor.revision()
                    || !permit.catalogIncarnation().equals(descriptor.incarnationId())
                    || !permit.equals(authority.stages().get().requireCurrent(query))) {
                throw new SecurityException("Stage INSERT has lost its original manifest or table");
            }
        }

        Optional<MetaRetainedFileAdmission> file() {
            return query.retainedFileAuthority().map(current -> {
                if (!(current instanceof MetaRetainedFileAdmission original)) {
                    throw new SecurityException("Missing original FILE writer");
                }
                original.requireWriter(query, table);
                return original;
            });
        }

        void requireCurrent(Observed initial) {
            var access = query.stageImportWrite().isPresent() || file().isPresent()
                    ? authority.catalogs().insertAccess(query.userIdentity(), query.tenantId(),
                            table.catalog(), table.schema())
                    : authority.authorize(query.sqlSessionAdmission().orElseThrow(), table);
            if (!initial.equals(read(access))) throw new SecurityException("Lance INSERT parent changed");
        }
    }

    static MetaLanceInsert open(MetaManagedInsert authority, QuerySession query, ConnectorSession session,
            QualifiedTableName table, CatalogDescriptor descriptor, Access access) {
        var target = new Target(authority, query, session, table, descriptor, access.revision());
        var row = target.read(access);
        if (target.file().isPresent() && (row.blobParent().isEmpty() || !row.uri().startsWith("s3://"))) {
            throw new SecurityException("A FILE copy requires its original positive S3 Blob parent");
        }
        var key = new SourceTableKey(query.tenantId(), new SchemaTableName(table.schema(), table.table()));
        var declaration = originalDeclaration(key, row);
        var factory = new PluginConnectorHandleFactory(MetaLanceInsert.class.getClassLoader(), authority.secrets(),
                ignored -> Optional.empty(), ignored -> Optional.empty(), authority.pluginDirectory());
        try {
            ConnectorMetadata metadata;
            boolean isGenesis;
            SourceTableState source;
            try (var lease = factory.acquireService(descriptor.provider(), LanceDeclarationFormat.class).orElseThrow()) {
                var physical = lease.call(format -> format.project(descriptor.name(), declaration, row.version(), row.rows()));
                var blobParent=row.blobParent().map(ignored -> MetaBlobParent.from(descriptor,physical,row));
                if (blobParent.isEmpty() && !row.payloadSha256().equals(Sha256Digests.sha256Hex(physical.payload()))) {
                    throw new SecurityException("Managed Lance head differs from the original format payload");
                }
                // Allocation names the authorized SQL target but hashes the exact immutable physical payload.
                source = row.nameBinding().isEmpty() ? physical : new SourceTableState(key, physical.tableId(),
                        physical.datasetUri(), physical.generation(), physical.revision(), physical.version(),
                        physical.rows(), physical.schemaSha256(), physical.payload());
                var declared = lease.call(format -> format.restore(descriptor.name(), declaration));
                var genesis = row.nameBinding().isEmpty() && row.version() == 0 && row.rows() == 0
                        && row.parent().isEmpty() && query.stageImportWrite().isEmpty()
                        ? lease.call(format -> format.genesisInsert(descriptor.name(), declaration, session, () -> target.requireCurrent(row),
                                () -> authority.blobGenesis().get().requireCurrent(descriptor, session,
                                        new org.pangrova.connector.api.metadata.OriginalBlobCreateScope(declaration,
                                                descriptor.sourceDeclaration().deployment(), row.storageScope())),
                                names -> authority.blobGenesis().get().schema(descriptor, session,
                                        new org.pangrova.connector.api.metadata.OriginalBlobCreateScope(declaration,
                                                descriptor.sourceDeclaration().deployment(), row.storageScope()),
                                        declared.typedColumns(), names, access.deadline())))
                        : Optional.<ConnectorMetadata>empty();
                isGenesis = genesis.isPresent();
                if (blobParent.isPresent()) {
                    if (query.sqlSessionAdmission().isEmpty() && target.file().isEmpty() || query.stageImportWrite().isPresent())
                        throw new SecurityException("P2 extent APPEND requires its exact foreground SQL owner");
                    var ref=blobParent.orElseThrow().reference();
                    var controls=authority.blobGenesis().get();
                    java.util.function.Supplier<org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.GenesisRole> qualified=() ->
                            org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.metaBlobAppendRole(descriptor,session,ref,controls.workers());
                    metadata=lease.call(format -> format.extentAppend(descriptor.name(),source,ref,session,
                            ()->target.requireCurrent(row),qualified::get,names -> {
                                var observed=org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.observeManagedBlobSchema(
                                        descriptor,session,declared.typedColumns(),names,qualified.get().workers(),controls.client(),access.deadline());
                                target.requireCurrent(row);qualified.get();return observed;
                            }));
                } else metadata = genesis.orElseGet(() -> lease.call(format -> format.insert(descriptor.name(), physical,
                        row.nameBinding(), snapshot(descriptor, source, row),
                        row.parent().map(parent -> parent.manifest().revision()), session, () -> target.requireCurrent(row))));
            }
            var handle = (ConnectorCatalogHandle) factory.create(descriptor);
            return new MetaLanceInsert(target, row, source, factory, handle, metadata, isGenesis);
        } catch (RuntimeException | Error failure) {
            try {
                factory.shutdown();
            } catch (RuntimeException close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    static SourceTableState declaration(SourceTableKey key, Observed row) {
        return new SourceTableState(key, row.physicalId(), row.uri(), row.generation(), 1, 0, 0,
                row.schema().toByteArray(), row.document().toByteArray());
    }

    private static SourceTableState originalDeclaration(SourceTableKey current, Observed row) {
        var key = row.nameBinding().map(binding -> new SourceTableKey(current.tenant(),
                new SchemaTableName(current.table().schema(), binding.originalTable()))).orElse(current);
        return declaration(key, row);
    }

    static Optional<AcceptedSourceSnapshot> snapshot(CatalogDescriptor descriptor, SourceTableState source,
            Observed row) {
        return row.parent().map(root -> new AcceptedSourceSnapshot(descriptor.sourceDeclaration().deployment(),
                source.key().tenant(), source.tableId(), source.generation(), source.datasetUri(), source.version(),
                "_pangrova/prepared/" + root.fingerprint() + ".manifest",
                HexFormat.of().parseHex(root.manifest().sha256()), source.schemaSha256(),
                root.manifest().revision().sizeBytes(), "V2", root.fingerprint(), descriptor.revision(),
                row.storageScope()));
    }

    Optional<AcceptedSourceSnapshot> snapshot() {
        return snapshot(target.descriptor(), source, parent);
    }

    Optional<ExactReceipt> manifest() {
        return parent.parent().map(root -> root.manifest());
    }

    String nextPayloadSha256(long rows) {
        var descriptor = target.descriptor();
        try (var lease = factory.acquireService(descriptor.provider(), LanceDeclarationFormat.class).orElseThrow()) {
            var next = lease.call(format -> format.project(descriptor.name(), originalDeclaration(source.key(), parent),
                    Math.addExact(source.version(), 1), rows));
            return Sha256Digests.sha256Hex(next.payload());
        }
    }

    @Override public void verify(SqlSessionAdmission session, QualifiedTableName table) {
        if (session != target.query().sqlSessionAdmission().orElseThrow() || !target.table().equals(table)) {
            throw new SecurityException("Lance INSERT session changed");
        }
        requireCurrent();
    }

    void verifyFile(QuerySession query, QualifiedTableName table) {
        var original = target.file().orElseThrow();
        original.requireWriter(query, table);
        if (parent.blobParent().isEmpty() || target.query().queryAuthority().orElseThrow()
                != query.queryAuthority().orElseThrow()) throw new SecurityException("FILE writer changed");
        requireCurrent();
    }

    void verifyStage(QuerySession query, QualifiedTableName table) {
        if (!target.table().equals(table) || query.stageImportWrite().isEmpty()
                || !target.query().stageImportWrite().equals(query.stageImportWrite())
                || !target.query().queryId().equals(query.queryId()) || query.sqlSessionAdmission().isPresent()) {
            throw new SecurityException("Stage child authority changed");
        }
        requireCurrent();
    }

    private void requireCurrent() {
        if (released) throw new SecurityException("Released Lance INSERT");
        target.requireCurrent(parent);
        if (blobGenesis) target.authority().blobGenesis().get().requireCurrent(target.descriptor(), target.session(),
                new org.pangrova.connector.api.metadata.OriginalBlobCreateScope(source,
                        target.descriptor().sourceDeclaration().deployment(), parent.storageScope()));
    }

    ConnectorTableMetadata declaration(ConnectorSession session, QualifiedTableName table, CatalogSnapshot catalog,
            Access access) {
        target.requireSession(session);
        if (!target.table().equals(table) || !catalog.matches(target.descriptor())
                || target.revision() != access.revision() || !target.query().tenantId().equals(access.tenant())) {
            throw new SecurityException("Lance INSERT planning scope changed");
        }
        return metadata.describeNamedTable(session, source.key().table()).orElseThrow();
    }

    boolean hasOriginalMedia(){ return parent.blobParent().isPresent(); }

    ManagedInsertAuthority.OriginalMediaTarget originalMediaTarget(QuerySession query, ConnectorSession connector) {
        target.requireSession(connector);
        if (released || target.query() != query
                || query.sqlSessionAdmission().isEmpty() && target.file().isEmpty()
                || query.stageImportWrite().isPresent() || parent.blobParent().isEmpty()) {
            throw new SecurityException("Original retained media requires this foreground positive P2 writer");
        }
        var descriptor=target.descriptor();
        var base=MetaBlobParent.from(descriptor,source,parent);
        var table=metadata.getTableHandle(connector,source.key().table());
        var controls=target.authority().blobGenesis().get();
        Runnable current=()->{
            requireCurrent();
            org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.metaBlobAppendRole(
                    descriptor,connector,base.reference(),controls.workers());
        };
        return new ManagedInsertAuthority.OriginalMediaTarget() {
            @Override public CatalogDescriptor descriptor() {
                current.run();
                return descriptor;
            }
            @Override public org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits limits() {
                current.run();
                return metadata.sqlOriginalInputLimits(connector,table).orElseThrow();
            }
            @Override public long version(){return base.reference().version();}
            @Override public org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection(){
                current.run();
                // This is only a declaration for SQL policy compilation. No bytes can be read with it.
                return new org.pangrova.connector.api.metadata.table.ConnectorReadSelection(table,
                        metadata.getTableReadMetadata(connector,table),metadata.getTableStatistics(connector,table),
                        org.pangrova.connector.api.enums.ReadSnapshotState.SNAPSHOT,java.util.OptionalLong.of(version()),
                        "lance-v1:"+base.reference().membershipId()+":"+java.util.HexFormat.of().formatHex(base.reference().manifestSha256()),
                        Optional.empty(),metadata.observeVersion(connector,table),Optional.empty());
            }
            @Override public org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput read(
                    org.pangrova.query.lifecycle.QueryStateMachine state,org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.MediaSelection cell) {
                if (target.file().isPresent()) throw new SecurityException("A FILE write cannot select a Blob cell");
                current.run();
                var key=target.table();
                var declared=metadata.getTableMetadata(connector,table);
                if(!declared.columns().contains(cell.column()) || cell instanceof org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobSlice slice
                        && (slice.version()!=version() || slice.ordinal()>=declared.columns().size()
                        || !declared.columns().get(slice.ordinal()).equals(cell.column())
                        || !table.supportsBlobWindow(slice.column(),slice.stableRowId()))) throw new SecurityException("Changed original slice selection");
                var catalogs=target.authority().catalogs();
                catalogs.requireSourceReference(query.userIdentity(),query.tenantId(),key.catalog(),key.schema(),key.table());
                var access=catalogs.read(query.tenantId(),query.userIdentity().principal());
                if(access.revision()!=target.revision())throw new SecurityException("Changed SQL source ACL revision");
                var reader=MetaBlobQueryRead.open(access,descriptor,key,connector,state,parent,parent.blobParent().orElseThrow().field(),2,
                        controls.sourceFrames().get(),row->{
                            try(var plugin=factory.acquireService(descriptor.provider(),LanceDeclarationFormat.class).orElseThrow()){
                                var nativeState=plugin.call(format->format.project(descriptor.name(),declaration(source.key(),row),row.version(),row.rows()));
                                return MetaBlobParent.from(descriptor,nativeState,row).held(nativeState);
                            }
                        },controls);
                var input=reader.retainedInput(org.pangrova.connector.api.index.SnapshotPinOwner.forOriginalRetainedMedia(query.queryId()),cell);
                current.run();
                if (!query.queryId().equals(input.getExecutionId()) || !cell.column().equals(input.getDestinationColumn())
                        || input.getSelection().getFieldId() != parent.blobParent().orElseThrow().field()
                        || !cell.column().equals(input.getSelection().getFieldName())
                        || !org.pangrova.connector.api.index.SnapshotPinOwner.forOriginalRetainedMedia(query.queryId())
                                .id().equals(input.getSourceHoldId())) throw new SecurityException("Changed original retained source");
                bindMedia(input);
                return input;
            }
        };
    }

    private synchronized void bindMedia(org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput input) {
        if (retainedFile != null || retainedInput != null && !retainedInput.equals(input)) {
            throw new SecurityException("Original retained source already selected");
        }
        retainedInput = input;
    }

    synchronized void bindRetainedFile(QuerySession query, ConnectorSession connector,
            org.pangrova.protocol.catalog.OriginalRetainedFile file) {
        target.requireSession(connector);
        if (released || target.query() != query
                || query.sqlSessionAdmission().isEmpty() && target.file().isEmpty()
                || query.stageImportWrite().isPresent() || parent.blobParent().isEmpty()
                || !source.datasetUri().startsWith("s3://") || target.table().equals(file.source())
                || !query.queryId().equals(file.executionId()) || !query.tenantId().equals(file.snapshot().tenant())
                || source.tableId().equals(file.snapshot().tableId()) || source.datasetUri().equals(file.snapshot().datasetUri())
                || retainedInput != null || retainedFile != null && !retainedFile.inputSha256().equals(file.inputSha256())) {
            throw new SecurityException("FILE input differs from its original S3 append or held source");
        }
        requireCurrent();
        target.file().ifPresent(original -> original.requireInput(file));
        retainedFile = file;
    }

    synchronized Optional<Approval> selectRetainedInput(org.pangrova.coordinator.query.execution.WritePolicyObservation observation) {
        if (retainedFile != null) {
            requireCurrent();
            return Optional.of(select(ManagedInsertAuthority.authorizeOriginalFile(target.table(), retainedFile, observation)));
        }
        var input = retainedInput;
        if (input == null) return Optional.empty();
        requireCurrent();
        return Optional.of(select(ManagedInsertAuthority.authorizeOriginalMedia(target.table(),
                input.getDestinationColumn(), observation)));
    }

    private synchronized void requireRetainedAllocation(org.pangrova.protocol.v2.LanceWriteBinding binding) {
        var actual = binding.getOriginalInputAllocation();
        var selected = retainedInput;
        if (actual.hasRetainedFile() != (retainedFile != null) || retainedFile != null
                && !retainedFile.inputSha256().equals(Sha256Digests.sha256Hex(actual.getRetainedFile().toByteArray()))) {
            throw new SecurityException("Original allocated FILE input differs from the held member");
        }
        if (retainedFile != null) {
            org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.requireRetainedFile(
                    binding, target.query().queryId(), target.query().tenantId());
        }
        if (actual.hasRetainedMedia() != (selected != null) || selected != null && !selected.equals(actual.getRetainedMedia())) {
            throw new SecurityException("Original allocated Blob input differs from the authorized native selection");
        }
    }

    @Override public ConnectorMetadata metadata() { return metadata; }

    @Override public Approval select(WriteAuthorizationReceipt receipt) {
        if (target.file().isPresent() && retainedFile == null) {
            throw new SecurityException("A private FILE write cannot replace its input");
        }
        if (blobGenesis) return new Genesis(this, receipt);
        if (parent.blobParent().isPresent()) return new ExtentAppend(this,receipt);
        return target.query().stageImportWrite().<Approval>map(permit -> new Child(this, receipt, permit))
                .orElseGet(() -> new Foreground(this, receipt));
    }

    @Override public synchronized void release() {
        if (!released) {
            catalog.shutdown();
            released = true;
        }
        factory.shutdown();
    }

    private interface Approved extends ManagedInsertAuthority.LanceApproval {
        MetaLanceInsert lease();

        @Override default Optional<QuerySession.RetainedFileAuthority> retainedFileAuthority() {
            return lease().target.query().retainedFileAuthority();
        }

        @Override default ConnectorCatalogHandle catalog() { return lease().catalog; }
        @Override default ConnectorMetadata metadata() { return lease().metadata; }
        @Override default SourceTableState source() { return lease().source; }
        @Override default long snapshotId() { return source().version(); }
        @Override default String tableUuid() { return source().tableId(); }

        @Override default void requireIssuedReceipt(TaskRequest task, byte[] fragment) {
            if (!lease().target.query().queryId().equals(task.getAttempt().getQueryOrJobId())) {
                throw new SecurityException("Lance receipt belongs to another query");
            }
            if (this instanceof Genesis) {
                var binding=task.getExecutionOptions().getWrite().getOutputBinding().getLance();
                if (binding.getOperation()!=org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                        || binding.hasBaseSnapshot() || binding.getExpectedReadVersion()!=0
                        || !binding.getDatasetUri().equals(source().datasetUri())
                        || !binding.getSchemaFenceSha256().getDigest().equals(ByteString.copyFrom(source().schemaSha256()))) {
                    throw new SecurityException("Blob CREATE winner differs from its original empty table");
                }
                org.pangrova.protocol.catalog.OriginalArrowInputReceiptCodec.require(task, fragment);
            } else if (this instanceof ExtentAppend append) {
                var binding=task.getExecutionOptions().getWrite().getOutputBinding().getLance();
                lease().requireRetainedAllocation(binding);
                var base=append.originalParent();
                if (binding.getOperation()!=org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                        || !binding.hasBaseSnapshot() || binding.getExpectedReadVersion()!=base.version()
                        || !base.datasetUri().equals(binding.getDatasetUri()) || binding.getBaseSnapshot().getClosureProfileValue()!=2
                        || !org.pangrova.protocol.source.SourceSnapshotCodec.encodeExtent(base,binding.getCatalog()).equals(binding.getBaseSnapshot())) {
                    throw new SecurityException("Blob APPEND winner differs from the exact P2 parent");
                }
                org.pangrova.protocol.catalog.OriginalArrowInputReceiptCodec.require(task,fragment);
            } else {
                LanceOrdinaryTerminalWinners.requireIssued(task, fragment);
            }
            var elected = new Election(task, ByteString.copyFrom(fragment));
            var previous = lease().winners.putIfAbsent(task.getAttempt().getTaskId(), elected);
            if (previous != null && !previous.equals(elected)) {
                throw new SecurityException("Lance winner attempt changed");
            }
        }

        @Override default Approval requireCurrent() {
            lease().requireCurrent();
            return this;
        }
    }

    static MetaLanceInsert accepted(ManagedInsertAuthority.LanceApproval approval) {
        if (!(approval instanceof Approved issued)) throw new SecurityException("Missing Lance issuance");
        issued.requireCurrent();
        return issued.lease();
    }

    long electedInputRows(org.pangrova.persistence.query.api.commit.WriteCommitEntry entry) {
        requireCurrent();
        return sourceElection.qualityRows(target.table(), source, entry);
    }

    static void bindRejectedWrite(CoordinatorMetaRuntime runtime,ManagedInsertAuthority.LanceApproval approval,
            org.pangrova.query.lifecycle.QueryStateMachine state,org.pangrova.metastore.client.WriteQualityRules.Original original,
            org.pangrova.persistence.query.api.commit.WriteCommitEntry entry,
            java.util.function.Supplier<org.pangrova.execution.api.ownership.ExecutionAnchor> grant,
            java.util.function.Supplier<Access> current) {
        var lease=accepted(approval);
        boolean blob = approval instanceof Genesis || approval instanceof ExtentAppend;
        if ((!blob && !(approval instanceof Foreground)) || blob != (lease.blobGenesis || lease.parent.blobParent().isPresent())) {
            throw new SecurityException("Rejected writer differs from its original Lance allocation");
        }
        var owner=original.owner().anchor();
        if(!owner.equals(state.journalGrant()) || !owner.executionId().equals(entry.queryId())
                || !entry.commitFingerprint().equals(original.commitFingerprint()) || !entry.authorizationReceipt().equals(approval.receipt())
                || !stableId(approval).equals(original.scope().tableUuid()))throw new SecurityException("Rejected Lance winner changed");
        var access=current.get();var descriptor=approval.catalog().getDescriptor();
        var deployment=new org.pangrova.connector.api.metadata.SourceCatalogDeployment(descriptor.name(),descriptor.incarnationId(),descriptor.revision());
        var storage=new org.pangrova.coordinator.metadata.OrdinaryPublicationStorage(lease.target.authority().secrets());
        Runnable terminalOwner=()->{
            access.requireLive();var active=grant.get();
            if(!MetaExecutionGrants.sameOrRenewed(owner,active) || !active.expiresAt().isAfter(java.time.Instant.now()))
                throw new SecurityException("Original rejected Lance writer lost its live retirement owner");
        };
        if (blob) {
            var elected = lease.sourceElection.reject(lease.target.table(), lease.source, entry);
            var fragments = new java.util.LinkedHashMap<TaskRequest, ByteString>();
            for (var task : elected) {
                var winner = lease.winners.get(task.getAttempt().getTaskId());
                if (winner == null || !winner.task().equals(task) || fragments.put(task, winner.fragment()) != null) {
                    throw new SecurityException("Changed rejected Blob winner");
                }
            }
            if (fragments.size() != lease.winnerCount() || fragments.size() != entry.fragments().size()
                    || !new java.util.HashSet<>(fragments.values()).equals(entry.fragments().stream()
                            .map(ByteString::copyFrom).collect(java.util.stream.Collectors.toSet()))) {
                throw new SecurityException("Incomplete rejected Blob roster");
            }
            var cleanup = storage.rejectedArrowInputs(descriptor, lease.source, fragments, terminalOwner);
            state.bindRejectedWriteCleanup(state.journalGrant(), cleanup);
            return;
        }
        var verified=MetaLanceWinners.require(runtime,approval,entry);
        state.bindRejectedWriteCleanup(state.journalGrant(),()->{
            try{storage.reclaimRejectedOrdinary(descriptor,verified.publication(),deployment,terminalOwner);}
            catch(java.io.IOException failure){throw new java.io.UncheckedIOException("Original rejected Lance retirement is unconfirmed",failure);}
        });
    }

    static UUID stableId(ManagedInsertAuthority.LanceApproval selected) {
        return accepted(selected).parent.uuid();
    }

    MetaBlobNativeStage genesisStage(CoordinatorMetaRuntime runtime, org.pangrova.persistence.query.api.commit.WriteCommitEntry entry,
            OrdinaryFileDeployment.Roster roster, org.pangrova.coordinator.metadata.NativeDatasetControlClient client) {
        var allocated=allocateGenesis(runtime,entry);
        var descriptor=target.descriptor();var controls=target.authority().blobGenesis().get();
        var root=parent.blobParent().map(ignored->MetaBlobParent.from(descriptor,source,parent));
        var role=root.isPresent()?org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.metaBlobAppendRole(
                descriptor,target.session(),root.orElseThrow().reference(),controls.workers())
                :org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.metaBlobGenesisRole(descriptor,target.session(),
                        new org.pangrova.connector.api.metadata.OriginalBlobCreateScope(declaration(source.key(),parent),
                                descriptor.sourceDeclaration().deployment(),parent.storageScope()),controls.workers());
        var append=root.map(original->new MetaBlobNativeStage.Append(original,stage->{
            var workflow=org.pangrova.metastore.client.MetaCallDeadline.start(allocated.deadline(),java.time.Duration.ofMinutes(1));
            var held=original.held(source);
            var name=new org.pangrova.metastore.client.LanceDeclarationClient.Name(target.query().tenantId(),target.session().getUser(),
                    target.revision(),descriptor.name(),descriptor.incarnationId(),descriptor.revision(),target.table().schema(),target.table().table());
            var receipts=new MetaBlobOriginalReceipts(runtime,allocated,name,parent,held,row->{
                try(var plugin=factory.acquireService(descriptor.provider(),LanceDeclarationFormat.class).orElseThrow()) {
                    var state=plugin.call(format->format.project(descriptor.name(),declaration(source.key(),row),row.version(),row.rows()));
                    return MetaBlobParent.from(descriptor,state,row).held(state);
                }
            },this::requireCurrent,workflow);
            return org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.originalMetaExtentSuccessor(descriptor,target.session(),
                    controls.workers(),client,controls.ossReader(),held,stage,receipts,this::requireCurrent);
        }));
        return MetaBlobNativeStage.from(allocated,entry,source,target.table().toString(),role,roster,runtime,client,this::requireCurrent,append);
    }

    String scope() { return parent.storageScope(); }

    TaskRequest winner(String id, byte[] fragment) {
        var selected = winners.get(id);
        if (selected == null || !selected.fragment().equals(ByteString.copyFrom(fragment))) {
            throw new SecurityException("Missing or changed Lance election");
        }
        return selected.task();
    }

    int winnerCount() { return winners.size(); }

    private record ExtentAppend(MetaLanceInsert lease, WriteAuthorizationReceipt receipt)
            implements Approved,ManagedInsertAuthority.BlobAppendApproval {
        @Override public void requireFileInput(org.pangrova.protocol.catalog.OriginalRetainedFile input) {
            requireCurrent();
            synchronized (lease) {
                if (lease.retainedFile == null || !lease.retainedFile.inputSha256().equals(input.inputSha256())) {
                    throw new SecurityException("Retained FILE changed before allocation");
                }
                lease.target.file().ifPresent(file -> file.requireInput(input));
            }
        }

        @Override public AcceptedSourceSnapshot originalParent() {
            return MetaBlobParent.from(lease.target.descriptor(),lease.source,lease.parent).reference();
        }
        @Override public void requireReleased(TaskRequest task,org.pangrova.protocol.rest.task.TaskStatusReport report,byte[] fragment) {
            requireCurrent();var released=org.pangrova.coordinator.query.task.OriginalSourceTaskSelection.released(task,report,fragment);
            requireIssuedReceipt(task,fragment);lease.sourceElection.release(released);
        }
    }

    private record Genesis(MetaLanceInsert lease, WriteAuthorizationReceipt receipt)
            implements Approved, ManagedInsertAuthority.BlobGenesisApproval {
        @Override public void requireReleased(TaskRequest task, org.pangrova.protocol.rest.task.TaskStatusReport report,
                byte[] fragment) {
            requireCurrent();
            var released = org.pangrova.coordinator.query.task.OriginalSourceTaskSelection.released(task, report, fragment);
            requireIssuedReceipt(task, fragment);
            lease.sourceElection.release(released);
        }
    }

    private synchronized org.pangrova.metastore.client.SourceTaskIntentCodec.Owner sourceTaskOwner(TaskRequest task,
            org.pangrova.metastore.client.SourcePublicationAuthorityClient.OriginalTaskRegistration registration) {
        if (!blobGenesis && parent.blobParent().isEmpty()) throw new SecurityException("Not the original P2 SQL source");
        requireCurrent();
        var session = target.query().sqlSessionAdmission();
        var file = target.file();
        var binding = file.map(MetaRetainedFileAdmission::binding).orElseGet(() ->
                CoordinatorMetaSqlSessionAdmission.initialQueryEvent(session.orElseThrow()));
        var admission = file.map(original -> original.requireInput(java.util.Objects.requireNonNull(retainedFile)))
                .orElseGet(() -> CoordinatorMetaSqlSessionAdmission.sourceAdmission(session.orElseThrow(), binding.owner()));
        var descriptor = target.descriptor();
        var id = new org.pangrova.metastore.client.SourcePublicationIntentCodec.SourceIdentity(
                source.key().tenant(), descriptor.name(), source.key().table().schema(), source.key().table().table(),
                source.tableId(), source.datasetUri(), descriptor.incarnationId(), source.generation(),
                descriptor.revision(), parent.storageScope());
        var owner = new org.pangrova.metastore.client.SourceTaskIntentCodec.Owner(id, binding.owner(),
                binding.subject().principal(), admission,
                HexFormat.of().formatHex(registration.authorizationReceiptSha256()), parent.revision(), parent.version(),
                HexFormat.of().formatHex(source.schemaSha256()), Optional.ofNullable(retainedInput).map(input -> {
                    var response = org.pangrova.protocol.v2.RuntimeCommandResponse.newBuilder().setSuccess(true)
                            .setPayload(com.google.protobuf.Any.pack(input.getOriginalPlan())).build();
                    return new org.pangrova.metastore.client.SourceTaskIntentCodec.RetainedMedia(
                            input.getSelection().getFieldId(), Sha256Digests.sha256Hex(input.toByteArray()),
                            Sha256Digests.sha256Hex(response.toByteArray()));
                }), Optional.ofNullable(retainedFile).map(org.pangrova.protocol.catalog.OriginalRetainedFile::inputSha256));
        requireRetainedAllocation(task.getExecutionOptions().getWrite().getOutputBinding().getLance());
        return owner;
    }
    void attestOriginalTaskPlan(CoordinatorMetaRuntime runtime,TaskRequest task,
            org.pangrova.metastore.client.SourcePublicationAuthorityClient.OriginalTaskRegistration original,
            org.pangrova.metastore.client.MetaCallDeadline workflow) {
        var owner=sourceTaskOwner(task,original);
        var plan=sourceElection.originalPlan(owner,task,original);
        var file = target.file();
        if (file.isPresent()) {
            file.orElseThrow().attestBlobTaskPlan(runtime, plan, parent.uuid(), target.revision(),
                    original.absoluteDeadline(), workflow);
        } else {
            CoordinatorMetaSqlSessionAdmission.attestBlobTaskPlan(target.query().sqlSessionAdmission().orElseThrow(),
                    runtime,plan,parent.uuid(),target.revision(),original.absoluteDeadline(),workflow);
        }
    }
    void requireSubmittedBlob(TaskRequest task, String worker) {
        requireCurrent();
        requireRetainedAllocation(task.getExecutionOptions().getWrite().getOutputBinding().getLance());
        sourceElection.requireRegistered(task, worker);
    }

    void registeredGenesis(TaskRequest task,
            org.pangrova.metastore.client.SourcePublicationAuthorityClient.OriginalTaskRegistration original,MetaSourceObjects frames){
        sourceElection.register(sourceTaskOwner(task,original), task, original, frames);
    }
    void electOriginalBeforeQuality(CoordinatorMetaRuntime runtime, org.pangrova.persistence.query.api.commit.WriteCommitEntry entry){
        requireCurrent();
        sourceElection.elect(runtime,target.table(),source,entry,this::requireCurrent);
    }

    MetaBlobSourceElection.Allocated allocateGenesis(CoordinatorMetaRuntime runtime,
            org.pangrova.persistence.query.api.commit.WriteCommitEntry entry) {
        if (!blobGenesis && parent.blobParent().isEmpty()) throw new SecurityException("Not the original P2 SQL source");
        requireCurrent();
        return sourceElection.allocate(runtime, target.table(), source, entry, this::requireCurrent);
    }

    private record Foreground(MetaLanceInsert lease, WriteAuthorizationReceipt receipt) implements Approved {}

    record Child(MetaLanceInsert lease, WriteAuthorizationReceipt receipt, StageImportWritePermit permit)
            implements Approved, ManagedInsertAuthority.StageApproval {
        Access stageAccess(QueryStateEvent event) {
            requireOriginal(event);
            var selected = lease.target;
            var access = selected.authority().catalogs().insertAccess(selected.query().userIdentity(),
                    selected.query().tenantId(), selected.table().catalog(), selected.table().schema());
            if (!lease.parent.equals(selected.read(access))) {
                throw new SecurityException("Stage parent changed before publication");
            }
            return access;
        }

        void requireOriginal(QueryStateEvent event) {
            var query = lease.target.query();
            var service = lease.target.authority().stages().get();
            var request = service.originalRequest(query);
            service.requireOriginal(query, event.sql(), request);
            var actor = new SourceIssuerIntentCodec.Owner(query.tenantId(), query.userIdentity().principal());
            var expected = MetaQueryJournalPublisher.stageRequest(actor, request);
            var accepted = event.acceptance();
            if (accepted == null || !event.queryId().equals(permit.childExecutionId())
                    || !accepted.principal().equals(expected.principal())
                    || !accepted.idempotencyKeyDigest().equals(expected.idempotencyKeyDigest())
                    || !accepted.requestFingerprint().equals(expected.requestFingerprint())) {
                throw new SecurityException("Changed Stage child acceptance");
            }
        }
    }
}
