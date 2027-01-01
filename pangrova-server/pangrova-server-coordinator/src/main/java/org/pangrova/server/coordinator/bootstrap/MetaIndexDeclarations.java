package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.indexing.PhysicalIndexColumnAuthority;
import org.pangrova.coordinator.indexing.ddl.GeneratedAnnIndexInputResolver;
import org.pangrova.coordinator.indexing.ddl.ManagedIndexDeclarations;
import org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement.Enrollment;
import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.task.ShowIndexesTask;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.build.IndexBuildResult;
import org.pangrova.indexing.api.exception.IndexAlreadyExistsException;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.metastore.client.IndexAuthorityClient.Definition;
import org.pangrova.metastore.client.IndexAuthorityClient.Directory;
import org.pangrova.metastore.client.IndexAuthorityClient.Row;
import org.pangrova.parser.api.ast.statement.AlterIndexStatement;
import org.pangrova.parser.api.ast.statement.CreateIndexStatement;
import org.pangrova.parser.api.ast.statement.DropIndexStatement;
import org.pangrova.parser.api.ast.statement.ShowIndexesStatement;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.types.value.TypedRow;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

/** SQL access to the directory of declarations for one managed table incarnation. */
record MetaIndexDeclarations(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, java.util.function.Supplier<Optional<MetaScalarBuildService>> builders,
        Optional<CoordinatorNativeIndexOutputDeployment> nativeOutput, Optional<MetaIcebergNativeMembership> nativeProofReader,
        Optional<GeneratedInput> generatedInput, Optional<LanceInput> lanceInput) {
    record LanceInput(NativeDatasetControlBootstrap controls,
            org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess inventory) {
        LanceInput {
            java.util.Objects.requireNonNull(controls);
            java.util.Objects.requireNonNull(inventory);
        }
    }
    record GeneratedInput(MetaGeneratedOverlayReads overlay,
            GeneratedAnnIndexInputResolver.MeasurementAuthority measurements,
            Optional<Enrollment> readers, Optional<IcebergOssGeneratedSourceQualification> oss) {}

    MetaIndexDeclarations(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection, SecretResolver secrets,
            java.util.function.Supplier<Optional<MetaScalarBuildService>> builders) {
        this(catalogs,projection,secrets,builders,Optional.empty(),Optional.empty(),Optional.empty(),Optional.empty());
    }
    void register(MetadataExecutionFactory factory) {
        factory.registerTask(CreateIndexStatement.class, this::create);
        factory.registerTask(ShowIndexesStatement.class, this::show);
        factory.registerTask(DropIndexStatement.class, this::drop);
        factory.registerTask(AlterIndexStatement.class, this::rebuild);
    }

    private StatementResult create(CreateIndexStatement statement, StatementExecutionContext context) {
        if ("format".equals(statement.properties().get("storage")) && "BTREE".equalsIgnoreCase(statement.indexType())) {
            var input = lanceInput.orElseThrow(() -> new CatalogBackendException("No qualified B-tree deployment"));
            return MetaOfficialOssBtreePublication.create(statement, context, catalogs, projection, input, secrets);
        }
        var selected = select(statement.tableName().parts(), context, true);
        var source = source(selected);
        var shape = ManagedIndexDeclarations.create(statement, selected.table(), source.metadata());
        source.requireColumns(shape.columns());
        var current = selected.find(statement.indexName());
        if (current.isPresent()) {
            if (statement.ifNotExists()) {
                var row = current.orElseThrow();
                return selected.createResult(row.id(), state(row));
            }
            throw new IndexAlreadyExistsException(statement.indexName(), selected.table().toString());
        }
        var definition = new Definition(statement.indexName(), shape.type().getStableId(), shape.columns(),
                shape.properties(), source.input().snapshot());
        UUID id = UUID.randomUUID();
        var build = prepareScalar(selected, definition, source);
        var nativeLaunch=prepareNative(context,selected,id,0,definition,source);
        commit(context, selected, id, 0, Optional.of(definition), nativeLaunch, source.input().expiresAt());
        build.ifPresent(value -> submitScalar(selected, id, 0, definition, value));
        return selected.createResult(id, IndexState.BUILDING);
    }

    private StatementResult rebuild(AlterIndexStatement statement, StatementExecutionContext context) {
        var selected = select(statement.tableName().parts(), context, true);
        if (!statement.properties().isEmpty()) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                    "Format publication requires a native storage authority");
        }
        var row = selected.find(statement.indexName()).orElseThrow(MetaIndexDeclarations::missing);
        var source = source(selected);
        var previous = row.definition();
        source.requireColumns(previous.columns());
        ManagedIndexDeclarations.requireRebuild(selected.descriptor(row), selected.table(), source.metadata());
        var next = new Definition(previous.name(), previous.type(), previous.columns(),
                previous.properties(), source.input().snapshot());
        int generation = Math.incrementExact(row.generation());
        var build = prepareScalar(selected, next, source);
        var nativeLaunch=prepareNative(context,selected,row.id(),generation,next,source);
        commit(context, selected, row.id(), generation, Optional.of(next), nativeLaunch, source.input().expiresAt());
        build.ifPresent(value -> submitScalar(selected, row.id(), generation, next, value));
        return selected.createResult(row.id(), IndexState.BUILDING);
    }

    /** Native jobs are never admitted as free-standing work or handed to the JVM scalar builder. */
    private Optional<IndexAuthorityClient.NativeLaunch> prepareNative(StatementExecutionContext context,Selection selected,
            UUID id,int generation,Definition definition,Source source) {
        if(!IndexType.fromStableId(definition.type()).requiresNativeArtifact())return Optional.empty();
        var installed=nativeOutput.orElseThrow(()->new CatalogBackendException("Missing qualified Native index Writer deployment"));
        if(!source.wholeReadable())throw denied();
        var catalog=projection.getCatalogDescriptor(selected.table().catalog()).filter(selected.catalog()::matches)
                .filter(MetaCatalogDeploymentProjection::managedIceberg).orElseThrow(MetaIndexDeclarations::denied);
        var original=MetaScalarOriginal.select(selected.access(),selected.directory(),catalog,selected.table(),secrets,source.selection(),source.input())
                .orElseThrow(MetaIndexDeclarations::denied);
        var at=Instant.now();var descriptor=selected.descriptor(new Row(id,generation,definition,at,at,Optional.empty()));
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        var generated = Optional.<GeneratedAnnIndexInputResolver.Held>empty();
        if (descriptor.indexType() == IndexType.VECTOR
                && !PhysicalIndexColumnAuthority.supports(source.selection(), descriptor.columnNames())) {
            var input = generatedInput.orElseThrow(MetaIndexDeclarations::denied);
            generated = Optional.of(input.overlay().retainIndexInput(selected.access(), binding.owner(),
                    binding.acceptanceSha256(), selected.table(), catalog, original, descriptor.columnNames().get(0), input));
        }
        return Optional.of(MetaNativeIndexDdl.plan(installed, binding.owner(), selected.table(),
                selected.directory().scope().principal(), descriptor, original, at, generated));
    }

    private record PreparedScalar(
            MetaScalarBuildService service,
            MetaScalarOriginal original,
            MetaScalarObjectWrite.Output output,org.pangrova.metadata.api.catalog.CatalogDescriptor catalog) {}

    /** Open no writer until all immutable metadata preflight has succeeded and CREATE actually committed. */
    private Optional<PreparedScalar> prepareScalar(Selection selected, Definition definition, Source source) {
        if (IndexType.fromStableId(definition.type()).requiresNativeArtifact() || !source.wholeReadable()) return Optional.empty();
        return builders.get()
                .flatMap(
                        installed -> {
                            var catalog =
                                    projection
                                            .getCatalogDescriptor(selected.table().catalog())
                                            .filter(selected.catalog()::matches)
                                            .filter(MetaCatalogDeploymentProjection::managedIceberg)
                                            .orElseThrow(MetaIndexDeclarations::denied);
                            var sourceFiles = source.input().membershipSha256().isPresent()
                                    && source.input().metadata().provider() == org.pangrova.common.enums.StorageType.OSS
                                    && IndexType.fromStableId(definition.type()) == IndexType.HASH
                                    ? MetaNativeScalarOriginal.select(selected.access(),selected.directory(),catalog,selected.table(),
                                            secrets,source.selection(),source.input(),nativeProofReader)
                                    : MetaScalarOriginal.select(selected.access(),selected.directory(),catalog,selected.table(),
                                            secrets,source.selection(),source.input());
                            return sourceFiles
                                    .flatMap(
                                            original ->
                                                    MetaScalarObjectWrite.select(
                                                                    installed.root(),
                                                                    installed.output(),
                                                                    original,
                                                                    selected.directory().scope(),
                                                                    catalog,
                                                                    secrets)
                                                            .map(
                                                                    output ->
                                                                            new PreparedScalar(
                                                                                    installed,
                                                                                    original,
                                                                                    output,catalog)));
                        });
    }

    private Optional<CompletableFuture<IndexBuildResult>> submitScalar(
            Selection selected, UUID id, int generation, Definition definition, PreparedScalar prepared) {
        var access = selected.access();
        var view = selected.client().read(selected.directory().scope(), access.deadline(), access.workflow());
        if (view instanceof IndexAuthorityClient.Refused refusal) throw rejected(refusal.reason());
        if (!(view instanceof Directory current) || !current.tableUuid().equals(selected.directory().tableUuid())) {
            throw new CatalogBackendException("Index declaration changed before build");
        }
        var row = current.rows().stream().filter(r -> r.id().equals(id) && r.generation() == generation
                && r.definition().equals(definition)).findFirst().orElseThrow(() ->
                        new CatalogBackendException("Index generation superseded before build"));
        if (row.activeRevision().isPresent()) return confirmedPublication(access, current, row);
        var snapshot = new Selection(access, selected.catalog(), selected.table(), selected.client(), current);
        var writer = new MetaScalarBuild(access.runtime(), prepared.service().builder(),
                prepared.service().referencePeer(), prepared.catalog(), secrets);
        return Optional.of(writer.submit(snapshot.descriptor(row), current, prepared.original(), prepared.output(),
                access.deadline(), access.workflow()));
    }

    AutoCloseable startReconciliation(java.util.function.Supplier<org.pangrova.persistence.coordination.api.lease.DistributedLease> leases) {
        return new MetaScalarReconcile(catalogs::indexWorkRuntime,leases,this);
    }

    IndexAuthorityClient.NativeLaunch planCommittedText(org.pangrova.metastore.client.IndexCommitWork.TextHolder cut) {
        var held=cut.holder();var access=catalogs.committedIndexAccess(held);
        var catalog=access.catalog(held.catalog()).filter(c->c.incarnationId().equals(held.incarnation())).orElseThrow(MetaIndexDeclarations::denied);
        projection.requireCurrent(held.tenant(),List.of(catalog));var table=new QualifiedTableName(held.catalog(),held.schema(),held.table());
        var scope=new IndexAuthorityClient.Scope(held.tenant(),held.principal(),access.revision(),held.catalog(),held.incarnation(),catalog.revision(),held.schema(),held.table());
        var client=access.runtime().indexAuthority();var view=client.read(scope,access.deadline(),access.workflow());
        if(!(view instanceof Directory directory)||!directory.tableUuid().equals(held.tableId()))throw denied();
        var selected=new Selection(access,catalog,table,client,directory);
        var old=directory.rows().stream().filter(r->r.id().equals(held.indexId())&&Math.incrementExact(r.generation())==held.generation()
                &&r.definition().type()==2&&r.definition().snapshot().headRevision()<cut.snapshot().headRevision()).findFirst().orElseThrow(MetaIndexDeclarations::denied);
        var source=source(selected);if(!source.wholeReadable()||!source.input().snapshot().equals(cut.snapshot())||
                !source.input().signedRosterSha256().filter(cut.roster()::equals).isPresent())throw denied();
        var d=old.definition();source.requireColumns(d.columns());
        var def=new Definition(d.name(),d.type(),d.columns(),d.properties(),cut.snapshot());var now=Instant.now();
        var metadata=projection.getCatalogDescriptor(table.catalog()).filter(catalog::matches).filter(MetaCatalogDeploymentProjection::managedIceberg).orElseThrow(MetaIndexDeclarations::denied);
        var sdk=MetaScalarOriginal.select(access,directory,metadata,table,secrets,source.selection(),source.input()).orElseThrow(MetaIndexDeclarations::denied);
        var launch=MetaNativeIndexDdl.forAttempt(nativeOutput.orElseThrow(MetaIndexDeclarations::denied),cut.attempt(),table,held.principal(),
                selected.descriptor(new Row(old.id(),held.generation(),def,old.created(),now,Optional.empty())),sdk,now);
        access.requireLive();return launch;
    }

    /** Absent only when the exact active publication has already been verified. */
    Optional<CompletableFuture<IndexBuildResult>> submitCommitted(
            org.pangrova.metastore.client.IndexCommitWork.Holder held) {
        var access=catalogs.committedIndexAccess(held);
        var catalog=access.catalog(held.catalog()).filter(c -> c.incarnationId().equals(held.incarnation()))
                .orElseThrow(MetaIndexDeclarations::denied);
        projection.requireCurrent(held.tenant(), List.of(catalog));
        var table=new QualifiedTableName(held.catalog(),held.schema(),held.table());
        var scope=new IndexAuthorityClient.Scope(held.tenant(),held.principal(),access.revision(),held.catalog(),held.incarnation(),
                catalog.revision(),held.schema(),held.table());
        var client=access.runtime().indexAuthority();
        var view=client.read(scope,access.deadline(),access.workflow());
        if (!(view instanceof Directory directory) || !directory.tableUuid().equals(held.tableId())) throw denied();
        var selected=new Selection(access,catalog,table,client,directory);
        var row=directory.rows().stream().filter(r -> r.id().equals(held.indexId()) && r.generation()==held.generation())
                .findFirst().orElseThrow(MetaIndexDeclarations::denied);
        if (row.activeRevision().isPresent()) return confirmedPublication(access, directory, row);
        var source=source(selected);
        if(!source.input().snapshot().equals(row.definition().snapshot())) throw denied();
        var prepared=prepareScalar(selected,row.definition(),source).orElseThrow(MetaIndexDeclarations::denied);
        return submitScalar(selected,row.id(),row.generation(),row.definition(),prepared);
    }

    private static Optional<CompletableFuture<IndexBuildResult>> confirmedPublication(
            CoordinatorMetaCatalogAuthority.Access access, Directory directory, Row row) {
        new MetaScalarIndex(access.runtime()).readActive(directory, row, access.deadline(), access.workflow());
        access.requireLive();
        return Optional.empty();
    }

    private StatementResult drop(DropIndexStatement statement, StatementExecutionContext context) {
        var selected = select(statement.tableName().parts(), context, true);
        var current = selected.find(statement.indexName());
        if (current.isPresent()) {
            var row = current.orElseThrow();
            commit(context, selected, row.id(), row.generation(), Optional.empty(), Optional.empty(), selected.directory().expires());
        } else if (!statement.ifExists()) {
            throw missing();
        }
        return StatementResult.fromRows(List.of(), selected.table().toString(), StatementCategory.INDEX);
    }

    private StatementResult show(ShowIndexesStatement statement, StatementExecutionContext context) {
        var selected = select(statement.tableName().parts(), context, false);
        var rows = selected.directory().rows().stream()
                .sorted(Comparator.comparing(row -> row.definition().name())).toList();
        boolean needsDetail = statement.withStatus() && rows.stream().anyMatch(MetaIndexDeclarations::activeScalar);
        var input = needsDetail ? statusSource(selected) : Optional.<Source>empty();
        var result = rows.stream().map(row -> showRow(selected, row, statement.withStatus(), input)).toList();
        selected.access().requireLive();
        return ShowIndexesTask.result(statement, result);
    }

    private static boolean activeScalar(Row row) {
        return row.activeRevision().isPresent()
                && !IndexType.fromStableId(row.definition().type()).requiresNativeArtifact();
    }

    private Optional<Source> statusSource(Selection selected) {
        try {
            var source = source(selected);
            if (source.input().columns().isEmpty()
                    || source.input().columns().size() != source.metadata().typedColumns().size()) {
                return Optional.empty();
            }
            source.requireColumns(source.metadata().typedColumns().stream().map(column -> column.name()).toList());
            return Optional.of(source);
        } catch (AccessDeniedException restricted) {
            return Optional.empty();
        }
    }

    private TypedRow showRow(Selection selected, Row row, boolean status, Optional<Source> input) {
        var descriptor = selected.descriptor(row);
        if(descriptor.indexType().requiresNativeArtifact()){
            var access=selected.access();
            var original=MetaNativeIndexEvidence.read(access.runtime(),selected.directory().scope(),selected.directory(),row,
                    access.deadline(),access.workflow());
            if(original.isPresent())return ManagedIndexDeclarations.showNative(descriptor,original.orElseThrow().manifest(),original.orElseThrow().splits().size(),status);
        }
        if (!status || input.isEmpty() || !activeScalar(row)) return ManagedIndexDeclarations.show(descriptor, status);
        var access = selected.access();
        var publication = new MetaScalarIndex(access.runtime()).readActive(selected.directory(), row,
                access.deadline(), access.workflow());
        return ManagedIndexDeclarations.showPublication(descriptor, publication.manifest(),
                Long.toString(input.orElseThrow().input().snapshot().snapshotId()));
    }

    private Selection select(List<String> name, StatementExecutionContext context, boolean mutation) {
        var session = context.session();
        var table = SessionTableNames.resolveTableRef(name, session);
        var access = catalogs.managedTableAccess(session.userIdentity(), session.tenantId(), table.catalog(),
                table.schema(), mutation);
        var catalog = access.catalog(table.catalog()).orElseThrow(MetaIndexDeclarations::denied);
        projection.requireCurrent(session.tenantId(), List.of(catalog));
        var client = access.runtime().indexAuthority();
        var scope = new IndexAuthorityClient.Scope(session.tenantId(), session.userIdentity().principal(),
                access.revision(), catalog.name(), catalog.incarnationId(), catalog.revision(),
                table.schema(), table.table());
        var response = client.read(scope, access.deadline(), access.workflow());
        if (response instanceof IndexAuthorityClient.Refused refusal) throw rejected(refusal.reason());
        access.requireLive();
        return new Selection(access, catalog, table, client, (Directory) response);
    }

    private Source source(Selection selected) {
        var scope = selected.directory().scope();
        var access = selected.access();
        var target = new IcebergInputReader.Target(scope.tenant(), scope.principal(), scope.authorizationRevision(),
                scope.catalog(), scope.incarnation(), scope.catalogRevision(), scope.schema(), scope.table());
        var result = access.runtime().managedIcebergCatalogAuthority().inputs().read(
                target, Optional.of(selected.directory().tableUuid()), Optional.empty(), Optional.empty(),
                access.deadline(), access.workflow());
        if (!(result instanceof IcebergInputReader.Input input)
                || !input.uuid().equals(selected.directory().tableUuid())
                || input.rowFilter().isPresent()) throw denied();
        var declaration = new MetaIcebergPlanningRead(projection, secrets)
                .declaration(selected.table(), selected.catalog(), access, input);
        return new Source(input, declaration.selection());
    }

    private void commit(StatementExecutionContext context, Selection selected, UUID id, int generation,
            Optional<Definition> definition, Optional<IndexAuthorityClient.NativeLaunch> nativeLaunch, Instant expiry) {
        var access = selected.access();
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        var until = Stream.of(access.deadline(), binding.admissionExpiry(), binding.owner().anchor().expiresAt(),
                selected.directory().expires(), expiry).min(Instant::compareTo).orElseThrow();
        var workflow = access.workflow();
        workflow.limit(until);
        var intent = new IndexAuthorityClient.Intent(binding.owner(), binding.acceptanceSha256(),
                selected.directory(), id, generation, definition, nativeLaunch);
        CoordinatorMetaSqlSessionAdmission.attestIndex(context.session().sqlSessionAdmission().orElseThrow(),
                access.runtime().sourceIssuerAuthority(), intent, until, workflow);
        projection.requireCurrent(access.tenant(), List.of(selected.catalog()));
        access.requireLive();
        if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) throw denied();
        var result = selected.client().submit(intent, until, workflow);
        if (result instanceof IndexAuthorityClient.Refused refusal) throw rejected(refusal.reason());
        if (!(result instanceof IndexAuthorityClient.Committed)) {
            throw new CatalogBackendException("Index declaration commit is unconfirmed");
        }
        access.requireLive();
    }

    private record Source(IcebergInputReader.Input input, ConnectorReadSelection selection) {
        ConnectorTableMetadata metadata() { return selection.declaration().requireExactDeclaration(); }


        boolean wholeReadable() {
            if (input.columns().isEmpty() || input.rowFilter().isPresent()
                    || input.columns().size() != metadata().typedColumns().size()) return false;
            try {
                requireColumns(metadata().typedColumns().stream().map(field -> field.name()).toList());
                return true;
            } catch (AccessDeniedException denied) {
                return false;
            }
        }

        void requireColumns(List<String> columns) {
            for (String column : columns) {
                var field = input.columns().stream().filter(c -> c.name().equals(column)).findFirst()
                        .orElseThrow(MetaIndexDeclarations::denied);
                var declared = metadata().typedColumns().stream().filter(c -> c.name().equals(column)).findFirst()
                        .orElseThrow(MetaIndexDeclarations::denied);
                if (!field.readable() || field.requiresMask()
                        || declared.fieldId().orElseThrow(MetaIndexDeclarations::denied) != field.id()) throw denied();
            }
        }
    }

    static IndexState state(Row row) {
        return row.activeRevision().isPresent() ? IndexState.READY : IndexState.BUILDING;
    }

    private record Selection(CoordinatorMetaCatalogAuthority.Access access, CatalogSnapshot catalog,
            QualifiedTableName table, IndexAuthorityClient client, Directory directory) {
        Optional<Row> find(String name) {
            return directory.rows().stream().filter(r -> r.definition().name().equals(name)).findFirst();
        }

        StatementResult createResult(UUID id, IndexState state) {
            access.requireLive();
            return StatementResult.fromRows(ManagedIndexDeclarations.createResult(id, state),
                    table.toString(), StatementCategory.INDEX);
        }

        IndexDescriptor descriptor(Row row) {
            var def = row.definition();
            var observed = state(row);
            String snapshot = Long.toString(def.snapshot().snapshotId());
            return new IndexDescriptor(row.id().toString(), def.name(), table.catalog(), table.schema(), table.table(),
                    def.columns(), IndexType.fromStableId(def.type()), def.properties(),
                    observed,
                    null, row.generation(), snapshot, observed == IndexState.READY ? snapshot : null,
                    row.created(), row.updated(), directory.scope().tenant());
        }
    }

    private static RuntimeException rejected(Reason reason) {
        if (reason == Reason.PERMISSION_DENIED) return denied();
        return new CatalogBackendException("Index declaration unavailable: " + reason);
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Index operation requires a current authorized table declaration");
    }

    private static PangrovaException missing() {
        return new PangrovaException(PangrovaErrorCode.METADATA_INDEX_NOT_FOUND, "Index is not active on this table");
    }
}
