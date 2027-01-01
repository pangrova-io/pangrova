package org.pangrova.coordinator.generation.read;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Type;
import org.pangrova.planner.metadata.PlanTable;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver.ResolvedRead;

import org.pangrova.query.api.session.QuerySession;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildMetadataStore;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.protocol.substrait.GeneratedValuesOverlayPlanBinder;
import org.pangrova.protocol.substrait.GeneratedValuesOverlayPlanBinder.ReadSite;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.coordinator.generation.source.GeneratedValueSourceEvidence;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.execution.split.NativeSplitAuthorizer;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

/** Binds protected query reads to generated values of their exact SDK declaration and source snapshot. */
public final class GeneratedValueReadResolver {
    private final GeneratedValueGenerationBindingResolver artifacts;
    private final Foreground foreground;

    /** Original SDK identity accompanying a SELECT's source policy, not a catalog name as authority. */
    public record FixedSource(GeneratedValueGenerationBindingResolver.SourceProof proof,
            String incarnation,long catalogRevision,String catalogProvider,String tableUuid) {}

    @FunctionalInterface public interface Foreground {
        Optional<ResolvedRead> resolve(QuerySession actor,QualifiedTableName table,String column,String snapshot,
                List<DataSplit> splits,FixedSource fixed,WriteDeclarationSnapshot declaration,GeneratedColumnSet columns);
    }

    public GeneratedValueReadResolver(Foreground foreground,CatalogRegistry catalogs) {
        this.foreground=java.util.Objects.requireNonNull(foreground); this.artifacts=null;
        var registry=java.util.Objects.requireNonNull(catalogs);
        sourceDeployment=(catalog,tenant)->RetainedCatalogDeployment.open(registry,catalog,tenant);
    }

    private final BiFunction<String, String, RetainedCatalogDeployment> sourceDeployment;

    /** Original query-bound format observations use the actor's existing lifecycle and deployment. */
    public GeneratedValueReadResolver(GenerationJobStore builds, GeneratedValueBuildMetadataStore metadata,
            java.util.function.Consumer<org.pangrova.generation.api.job.GenerationJob> sourceValidator,
            CatalogRegistry catalogs) {
        this.foreground=null;
        this.artifacts = new GeneratedValueGenerationBindingResolver(metadata, builds, sourceValidator);
        var registry = java.util.Objects.requireNonNull(catalogs);
        sourceDeployment = (catalog, tenant) -> RetainedCatalogDeployment.open(registry, catalog, tenant);
    }

    /** Resolves unsigned read-local templates; Native consumes objects only after exact task partitioning. */
    public BoundExecutionPlan bindReadOverlays(Plan plan, QuerySession actor,
            List<DataSplit> stageSplits, List<SplitSourceDescriptor> sources) {
        if (stageSplits.isEmpty()) {
            return new BoundExecutionPlan(plan.toByteArray(), List.of());
        }
        stageSplits.forEach(org.pangrova.generation.codec.source.GenerationSourceSplitValidator::validateSplit);
        var bySource = stageSplits.stream().collect(Collectors.groupingBy(DataSplit::getSourceId));
        var bindings = selectedBindings(sources);
        return GeneratedValuesOverlayPlanBinder.resolve(plan,
                reads -> selectOverlays(actor, reads, bySource, bindings));
    }

    private List<GeneratedValuesOverlayPlanBinder.ReadOverlay> selectOverlays(QuerySession actor,
            List<ReadSite> reads, Map<String, List<DataSplit>> bySource,
            Map<QualifiedTableName, SplitSourceDescriptor> bindings) {
        var overlays = new ArrayList<GeneratedValuesOverlayPlanBinder.ReadOverlay>();
        Map<QualifiedTableName, ReadSource> admittedSources = new HashMap<>();
        Map<PublicationRead, Optional<ResolvedRead>> publications = new HashMap<>();
        for (int ordinal = 0; ordinal < reads.size(); ordinal++) {
            var site = reads.get(ordinal);
            var read = site.read();
            if (!read.hasNamedTable() || read.getNamedTable().getNamesCount() != 3) continue;
            var table = QualifiedTableName.resolve(read.getNamedTable().getNamesList());
            var sourceSplits = bySource.get(table.toString());
            if (sourceSplits == null || sourceSplits.isEmpty()) continue;
            var source = admittedSources.computeIfAbsent(table,
                    key -> readSource(key, sourceSplits, bindings.get(key)));
            requireSchema(site.read(), source.schema, source.stableRowId);
            bindRead(actor, site, ordinal, source, publications, overlays);
        }
        return overlays;
    }

    private static Map<QualifiedTableName, SplitSourceDescriptor> selectedBindings(
            List<SplitSourceDescriptor> sources) {
        var bindings = new HashMap<QualifiedTableName, SplitSourceDescriptor>();
        for (var source : sources) {
            source.readBinding().ifPresent(binding -> {
                var table = new QualifiedTableName(source.catalogName(), source.schemaName(), source.tableName());
                var previous = bindings.putIfAbsent(table, source);
                if (previous != null && (!previous.readBinding().orElseThrow().equals(binding)
                        || previous.stableRowId() != source.stableRowId())) {
                    throw new IllegalStateException("Conflicting admitted read bindings for " + table);
                }
            });
        }
        return bindings;
    }

    private static ReadSource readSource(QualifiedTableName table, List<DataSplit> splits,
            SplitSourceDescriptor source) {
        if (source == null) {
            throw new IllegalStateException("Compiled read has no admitted connector binding for " + table);
        }
        var binding = source.readBinding().orElseThrow();
        var declaration = binding.declaration().requireExactDeclaration();
        var definitions = GeneratedColumnMetadataCodec.decode(declaration.properties());
        return new ReadSource(table, splits, binding, declaration, definitions, source.stableRowId());
    }

    private void bindRead(QuerySession actor, ReadSite site, int ordinal, ReadSource source,
                          Map<PublicationRead, Optional<ResolvedRead>> publications,
                          List<GeneratedValuesOverlayPlanBinder.ReadOverlay> overlays) {
        var deferred = source.definitions.getDefinitionsList().stream().filter(definition ->
                definition.getExecutionMode() == org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_ASYNC).toList();
        // A synchronous target is a physically stored value from its own table commit.
        // Only the explicitly deferred definitions may consult the separate generation publication.
        if (deferred.isEmpty()) return;
        var snapshot = source.snapshot();
        var declaration = source.captureGeneratedDeclaration();
        for (var definition : deferred) {
            if (!site.usesColumn(definition.getTargetColumn())) continue;
            String node = actor.queryId() + ":generated-read:" + ordinal + ":" + definition.getTargetColumn();
            var publication = new PublicationRead(source.table, definition.getTargetColumn(), snapshot);
            var template = publications.computeIfAbsent(publication, key ->
                    foreground!=null ? foreground.resolve(actor,key.table(),key.column(),key.snapshot(),source.splits,
                            sourceProof(actor,source),declaration,source.definitions)
                    : artifacts.resolveRetainedTemplate(actor.tenantId(), key.table().toString(),
                            key.column(), key.snapshot(), source.splits, () -> sourceProof(actor, source).proof(),
                            actor.queryId(), declaration));
            template.ifPresent(resolved -> overlays.add(new GeneratedValuesOverlayPlanBinder.ReadOverlay(
                    ordinal, site.read().getNamedTable().getNamesList(),
                    definition.getTargetColumn(), resolved.bind(node))));
        }
    }

    private FixedSource sourceProof(QuerySession actor, ReadSource source) {
        var selected = source.selected;
        var authority = actor.queryAuthority().orElseThrow();
        try (var operation = authority.enterOperation()) {
            var deployment = sourceDeployment.apply(source.table.catalog(), actor.tenantId());
            var session = SessionContextConverter.toConnectorSession(
                    actor, source.table.catalog(), source.table.schema());
            var owned = deployment.queryCatalog(session);
            var descriptor = owned.handle().getDescriptor();
            var expected = CatalogExecutionBindingFactory.from(descriptor);
            var authorizer = NativeSplitAuthorizer.prepare(owned.handle(), session);
            // Local files use the query-owned deployment for retention. A wire catalog is a
            // Worker storage instruction and must never be invented for those files.
            for (var split : source.splits) {
                if (!descriptor.provider().equals(split.getConnectorId())
                        || (split.hasCatalog() && !expected.equals(split.getCatalog()))
                        || !authorizer.bind(split).equals(split)) {
                    throw new IllegalStateException("Generated read differs from its selected deployment");
                }
            }
            var metadata = owned.metadata();
            var producer = selected.generatedSourceIdentity();
            if (producer.equals(selected.sourceIdentity())) {
                metadata.validateReadBinding(session, selected);
            } else {
                // A managed declaration is bound to a metadata receipt. Reopen only its exact
                // physical snapshot under this query and require both authorities to agree.
                var original = GeneratedValueSourceEvidence.select(source.table, source.snapshot(), session, metadata);
                if (!producer.equals(original.read().sourceIdentity())
                        || !selected.physicalOwner().orElseThrow().equals(original.evidence().owner())
                        || !selected.schemaIdentity().orElseThrow().equals(original.evidence().schema())) {
                    throw new IllegalStateException("Generated source differs from the authorized declaration");
                }
            }
            var selection = selected.physicalOwner().isPresent() && selected.schemaIdentity().isPresent()
                    ? new org.pangrova.connector.api.metadata.table.GeneratedValueReadEvidence(
                            selected.schemaIdentity().orElseThrow(),selected.physicalOwner().orElseThrow()).requireSelection(selected)
                    : GeneratedValueSourceEvidence.observe(session,metadata,selected).evidence();
            deployment.verifyCurrent();
            return new FixedSource(new GeneratedValueGenerationBindingResolver.SourceProof(
                    new NativeSourceIdentity(producer, selection.owner().identity()),deployment.fingerprint()),
                    descriptor.incarnationId(),descriptor.revision(),descriptor.provider(),selection.schema().tableIdentity().formatTableUuid());
        }
    }

    private record PublicationRead(QualifiedTableName table, String column, String snapshot) {}

    private static final class ReadSource {
        private final QualifiedTableName table;
        private final List<DataSplit> splits;
        private final ConnectorReadSelection selected;
        private final ConnectorTableMetadata declaration;
        private final GeneratedColumnSet definitions;
        private final NamedStruct schema;
        private final boolean stableRowId;
        private WriteDeclarationSnapshot digest;

        private ReadSource(QualifiedTableName table, List<DataSplit> splits,
                ConnectorReadSelection selected, ConnectorTableMetadata declaration, GeneratedColumnSet definitions,
                boolean stableRowId) {
            this.table = table;
            this.selected = selected;
            this.splits = splits;
            this.declaration = declaration;
            this.definitions = definitions;
            this.schema = NativeDatasetSchemaCompiler.compile(declaration.typedColumns()).schema();
            this.stableRowId = stableRowId;
        }

        /** Resolved only for deferred targets; metadata relations may enumerate distinct publications. */
        private String snapshot() {
            String value = singleSnapshot(splits);
            if (selected.snapshotId().isPresent()
                    && !Long.toString(selected.snapshotId().orElseThrow()).equals(value)) {
                throw new IllegalStateException("Generated query split differs from the admitted snapshot");
            }
            return value;
        }

        private WriteDeclarationSnapshot captureGeneratedDeclaration() {
            if (digest == null) {
                parseSnapshot(snapshot());
                digest = WriteDeclarationSnapshot.capture(table, declaration, definitions.toByteArray(), true);
            }
            return digest;
        }
    }

    static void requireSchema(ReadRel read, NamedStruct actual, boolean stableRowId) {
        if (stableRowId) {
            var expected = actual.toBuilder().addNames(PlanTable.STABLE_ROW_ID);
            expected.getStructBuilder().addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                    .setNullability(Type.Nullability.NULLABILITY_REQUIRED)));
            if (!read.getBaseSchema().equals(expected.build())) {
                throw new IllegalStateException("Stable row update scan differs from its exact declared schema");
            }
            return;
        }
        if (!read.hasBaseSchema() || !(read.getBaseSchema().equals(actual)
                || hasExactRetrievalIdentity(read.getBaseSchema(), actual))) {
            throw new IllegalStateException("Generated query compiled scan differs from its declared SDK schema");
        }
    }

    private static boolean hasExactRetrievalIdentity(NamedStruct read, NamedStruct declared) {
        var fields = org.pangrova.protocol.retrieval.RetrievalCandidateIdentity.PHYSICAL_FIELDS;
        int columns = declared.getStruct().getTypesCount();
        int names = declared.getNamesCount();
        if (read.getStruct().getTypesCount() != columns + fields.size()
                || read.getNamesCount() != names + fields.size()
                || !read.getNamesList().subList(0, names).equals(declared.getNamesList())
                || !read.getNamesList().subList(names, read.getNamesCount()).equals(fields)
                || !read.getStruct().toBuilder().clearTypes().build()
                        .equals(declared.getStruct().toBuilder().clearTypes().build())) {
            return false;
        }
        for (int index = 0; index < columns; index++) {
            if (!read.getStruct().getTypes(index).equals(declared.getStruct().getTypes(index))) return false;
        }
        var required = io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED;
        for (int index = 0; index < fields.size(); index++) {
            var type = read.getStruct().getTypes(columns + index);
            if (index == fields.size() - 1
                    ? !type.equals(io.substrait.proto.Type.newBuilder()
                            .setI64(io.substrait.proto.Type.I64.newBuilder().setNullability(required)).build())
                    : !type.equals(io.substrait.proto.Type.newBuilder()
                            .setString(io.substrait.proto.Type.String.newBuilder().setNullability(required)).build())) {
                return false;
            }
        }
        return true;
    }

    private static long parseSnapshot(String value) {
        try {
            long version = Long.parseLong(value);
            if (version <= 0 || !Long.toString(version).equals(value)) throw new NumberFormatException();
            return version;
        } catch (NumberFormatException invalid) {
            throw new IllegalStateException("Generated query requires a canonical positive snapshot", invalid);
        }
    }

    private static String singleSnapshot(List<DataSplit> splits) {
        var snapshots = splits.stream().map(DataSplit::getSourceSnapshot).distinct().toList();
        if (snapshots.size() != 1) {
            throw new IllegalStateException("Generated query read spans distinct source snapshots");
        }
        return snapshots.get(0);
    }
}
