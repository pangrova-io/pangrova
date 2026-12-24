package org.pangrova.coordinator.indexing;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
// behaviour: index.schema-eligibility

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.types.enums.PangrovaType;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class IndexSchemaGuardTest {
    private static final Instant NOW = Instant.parse("2026-11-26T00:00:00Z");

    @Test
    void anAsynchronousGeneratedSelectedColumnCannotReuseAnOrdinaryPhysicalIndex() {
        var fetcher = fetcher(descriptor(), new AtomicReference<>());
        var codec = org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec.encode(
                org.pangrova.protocol.v2.GeneratedColumnSet.newBuilder().setSchemaVersion(1)
                        .addDefinitions(org.pangrova.protocol.v2.GeneratedColumnDefinition.newBuilder()
                                .setTargetColumn("value")
                                .setCapability(org.pangrova.protocol.capability.BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                                .setLogicalModelName("model").addSourceColumns("original")
                                .setExecutionMode(org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_ASYNC)
                                .setOutputType(org.pangrova.protocol.type.VectorLogicalType.create(768))).build());
        var deferred = source(PangrovaType.BIGINT, true, Optional.empty(), codec);
        assertThat(fetcher.lookupIndexesForQuery("tenant", "lake.raw.items", "value", List.of(deferred), Map.of()))
                .isEmpty();
        var physical = source(PangrovaType.BIGINT, true);
        assertThat(fetcher.lookupIndexesForQuery("tenant", "lake.raw.items", "value",
                List.of(physical), Map.of())).hasSize(1);
        assertThat(fetcher.lookupIndexesForQuery("tenant", "lake.raw.items", "value",
                List.of(physical, deferred), Map.of())).isEmpty();
    }

    @Test
    void matchingSchemaUsesTheIndex() {
        var fetcher = fetcher(descriptor(), new AtomicReference<>());

        assertThat(fetcher.lookupIndexesForQuery(
                "tenant", "lake.raw.items", "value", List.of(source(PangrovaType.BIGINT, true)), Map.of()))
                .extracting(IndexDescriptor::indexId).containsExactly("index-1");
    }

    @Test
    void matchingSourceAndWriterCannotQualifyAnUnknownBinaryEnvelope() {
        var current = IndexGenerationFormat.currentScalar();
        var unsupported = new IndexGenerationFormat(current.formatId(), current.majorVersion() + 1,
                current.minorVersion(), current.schemaSha256(), current.writerBuildId());
        var fenced = new AtomicReference<IndexDescriptor>();
        var fetcher = fetcher(descriptor(), fenced, unsupported);
        assertThat(fetcher.lookupIndexesForQuery("tenant", "lake.raw.items", "value",
                List.of(source(PangrovaType.BIGINT, true)), Map.of())).isEmpty();
        assertThat(fenced).hasValue(null);
    }

    @Test
    void queryForAnotherCaseDistinctColumnDoesNotSelectTheBoundIndex() {
        var value = new ConnectorTableMetadata.Column("value", PangrovaType.BIGINT, OptionalInt.of(1), null);
        var other = new ConnectorTableMetadata.Column("Value", PangrovaType.BIGINT, OptionalInt.of(2), null);
        var metadata = new ConnectorTableMetadata(new SchemaTableName("raw", "items"),
                List.of("value", "Value"), List.of(value, other), Map.of());
        var identity = Optional.of(new ConnectorReadSchemaIdentity(
                new TableIdentity("TEST", "table-uuid", "file:///items", "schema-1"),
                "test-field-namespace", List.of(value, other), FieldIdStability.SELECTED_SOURCE));
        var binding = new ConnectorReadSelection(new ConnectorTableHandle() {},
                new ConnectorTableReadMetadata(metadata, TableDeclarationEvidence.EXACT),
                TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(1), "source-1",
                identity, Optional.empty(), Optional.of(new PhysicalSourceOwner("a".repeat(64))));
        var read = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "raw", "items")), Constraint.EMPTY, List.of("value", "Value"), Optional.of(binding));
        var fetcher = fetcher(descriptor(), new AtomicReference<>());

        assertThat(fetcher.lookupIndexesForQuery("tenant", "lake.raw.items", "Value", List.of(read), Map.of())).isEmpty();
        assertThat(fetcher.lookupIndexesForQuery("tenant", "lake.raw.items", "VALUE", List.of(read), Map.of())).isEmpty();
        assertThat(fetcher.lookupIndexesForQuery("tenant", "lake.raw.items", "value", List.of(read), Map.of()))
                .extracting(IndexDescriptor::indexId).containsExactly("index-1");
        assertThat(fetcher.lookupIndexesForQuery("tenant", "lake.raw.items", "VALUE",
                List.of(source(PangrovaType.BIGINT, true)), Map.of()))
                .extracting(IndexDescriptor::indexId).containsExactly("index-1");
    }

    @Test
    void legacyBindingNeverQualifiesEvenWhenSelectedColumnsMatch() {
        var fenced = new AtomicReference<IndexDescriptor>();
        var fetcher = fetcher(descriptor().withSourceSchemaFingerprint("a".repeat(64)), fenced);
        assertThat(fetcher.lookupIndexesForQuery("tenant", "lake.raw.items", "value",
                List.of(source(PangrovaType.BIGINT, true)), Map.of())).isEmpty();
        assertThat(fenced).hasValue(null);
    }

    @Test
    void selectedHistoricalSchemaMismatchSkipsWithoutChangingTheActiveDescriptor() {
        var fenced = new AtomicReference<IndexDescriptor>();
        var fetcher = fetcher(descriptor(), fenced);

        assertThat(fetcher.lookupIndexesForQuery(
                "tenant", "lake.raw.items", "value", List.of(source(PangrovaType.VARCHAR, true)), Map.of()))
                .isEmpty();
        assertThat(fenced).hasValue(null);
    }

    @Test
    void capturedCurrentDeclarationCanBeSupersededBeforeDispatch() {
        var fenced = new AtomicReference<IndexDescriptor>();
        var fetcher = fetcher(descriptor(), fenced);
        var captured = Optional.of(TableVersionToken.of("TEST", "table-uuid", "1", "schema-1"));

        assertThat(fetcher.lookupIndexesForQuery("tenant", "lake.raw.items", "value",
                List.of(source(PangrovaType.VARCHAR, true, captured)), Map.of())).isEmpty();
        assertThat(fenced).hasValue(null);
    }

    @Test
    void missingSchemaEvidenceFailsClosedWithoutFencing() {
        var fenced = new AtomicReference<IndexDescriptor>();
        var fetcher = fetcher(descriptor(), fenced);

        assertThat(fetcher.lookupIndexesForQuery(
                "tenant", "lake.raw.items", "value", List.of(source(PangrovaType.BIGINT, false)), Map.of()))
                .isEmpty();
        assertThat(fenced).hasValue(null);
    }

    @Test
    void missingPhysicalOwnerNeverQualifiesMatchingSnapshotAndSchema() {
        var known = source(PangrovaType.BIGINT, true);
        var selected = known.readBinding().orElseThrow();
        var unqualified = new ConnectorReadSelection(selected.handle(), selected.declaration(),
                selected.statistics(), selected.state(), selected.snapshotId(), selected.sourceIdentity(),
                selected.schemaIdentity(), selected.statisticsVersion(), Optional.empty());
        var source = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName(known.catalogName(), known.schemaName(), known.tableName())), known.constraint(), known.tableColumns(), Optional.of(unqualified));
        var fenced = new AtomicReference<IndexDescriptor>();
        assertThat(fetcher(descriptor(), fenced).lookupIndexesForQuery(
                "tenant", "lake.raw.items", "value", List.of(source), Map.of())).isEmpty();
        assertThat(fenced).hasValue(null);
    }

    @Test
    void ambiguousSelfJoinSchemasFailClosedWithoutChoosingTheFirstScan() {
        var fenced = new AtomicReference<IndexDescriptor>();
        var fetcher = fetcher(descriptor(), fenced);

        assertThat(fetcher.lookupIndexesForQuery(
                "tenant", "lake.raw.items", "value",
                List.of(source(PangrovaType.BIGINT, true), source(PangrovaType.VARCHAR, true)), Map.of()))
                .isEmpty();
        assertThat(fenced).hasValue(null);
    }

    @Test
    void sameSchemaDifferentSelectedSnapshotIsNotOneLookupScope() {
        var first = source(PangrovaType.BIGINT, true);
        var one = first.readBinding().orElseThrow();
        var other = new ConnectorReadSelection(one.handle(), one.declaration(), one.statistics(),
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(2), "source-2",
                one.schemaIdentity(), Optional.empty(), one.physicalOwner());
        var second = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName(first.catalogName(), first.schemaName(), first.tableName())), first.constraint(), first.tableColumns(), Optional.of(other));
        var fetcher = fetcher(descriptor(), new AtomicReference<>());
        assertThat(fetcher.lookupIndexesForQuery("tenant", "lake.raw.items", "value", List.of(first, second), Map.of()))
                .isEmpty();
        assertThat(IndexAwareSplitFetcher.selectedSnapshotToken(first, Map.of())).isEqualTo("1");
        assertThat(IndexAwareSplitFetcher.selectedSnapshotToken(first, Map.of("lake.raw.items", 1L))).isEqualTo("1");
        assertThat(IndexAwareSplitFetcher.selectedSnapshotToken(first, Map.of("lake.raw.items", 2L))).isNull();
        assertThat(IndexAwareSplitFetcher.selectedSnapshotToken(second, Map.of())).isEqualTo("2");
    }

    @Test
    void conflictingRequestedSnapshotNeverUsesAReadyCandidate() {
        var fetcher = fetcher(descriptor(), new AtomicReference<>());
        assertThat(fetcher.lookupIndexesForQuery("tenant", "lake.raw.items", "value",
                List.of(source(PangrovaType.BIGINT, true)), Map.of("lake.raw.items", 2L))).isEmpty();
    }

    @Test
    void missingIndexedColumnInSelectedSchemaSkipsWithoutDurableMutation() {
        var fenced = new AtomicReference<IndexDescriptor>();
        var fetcher = fetcher(descriptor(), fenced);
        var otherColumn = new ConnectorTableMetadata.Column(
                "other", PangrovaType.BIGINT, OptionalInt.of(2), null);
        var metadata = new ConnectorTableMetadata(
                new SchemaTableName("raw", "items"), List.of("other"), List.of(otherColumn), Map.of());
        var identity = Optional.of(new ConnectorReadSchemaIdentity(
                new TableIdentity("TEST", "table-uuid", "file:///items", "schema-2"),
                "test-field-namespace", List.of(otherColumn), FieldIdStability.SELECTED_SOURCE));
        var binding = new ConnectorReadSelection(
                new ConnectorTableHandle() {}, new ConnectorTableReadMetadata(metadata, TableDeclarationEvidence.EXACT),
                TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(1), "source-2",
                identity, Optional.empty(), Optional.of(new PhysicalSourceOwner("a".repeat(64))));
        var missingColumnSource = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "raw", "items")), Constraint.EMPTY, List.of("other"), Optional.of(binding));

        assertThat(fetcher.lookupIndexesForQuery(
                "tenant", "lake.raw.items", "value", List.of(missingColumnSource), Map.of())).isEmpty();
        assertThat(fenced).hasValue(null);
    }

    private static IndexAwareSplitFetcher fetcher(
            IndexDescriptor descriptor, AtomicReference<IndexDescriptor> fenced) {
        return fetcher(descriptor, fenced, IndexGenerationFormat.currentScalar());
    }

    private static IndexAwareSplitFetcher fetcher(IndexDescriptor descriptor,
            AtomicReference<IndexDescriptor> fenced, IndexGenerationFormat format) {
        IndexMetadataStore store = (IndexMetadataStore) Proxy.newProxyInstance(
                IndexSchemaGuardTest.class.getClassLoader(), new Class<?>[] {IndexMetadataStore.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "findPublishedIndexCandidates" -> {
                        String snapshot = (String) arguments[4];
                        if (!snapshot.equals(descriptor.lastIndexedSnapshotId())
                                || descriptor.columnNames().stream().noneMatch(((List<?>) arguments[5])::contains)) {
                            yield List.of();
                        }
                        yield List.of(new org.pangrova.persistence.indexing.api.metadata.PublishedIndexCandidate(
                                descriptor, "source-1", snapshot, descriptor.indexType().name(), format));
                    }
                    case "fenceIndexSchemaMismatch" -> {
                        fenced.set((IndexDescriptor) arguments[0]);
                        yield Optional.of(java.util.UUID.randomUUID());
                    }
                    case "toString" -> "IndexMetadataStoreTestDouble";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == arguments[0];
                    default -> throw new AssertionError(
                            "Unexpected IndexMetadataStore call: " + method.getName());
                });
        return new IndexAwareSplitFetcher(null, null, store, new org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator());
    }

    private static SplitSourceDescriptor source(PangrovaType type, boolean withSchemaIdentity) {
        return source(type, withSchemaIdentity, Optional.empty());
    }

    private static SplitSourceDescriptor source(PangrovaType type, boolean withSchemaIdentity,
                                                Optional<TableVersionToken> capturedVersion) {
        return source(type, withSchemaIdentity, capturedVersion, Map.of());
    }

    private static SplitSourceDescriptor source(PangrovaType type, boolean withSchemaIdentity,
            Optional<TableVersionToken> capturedVersion, Map<String, String> properties) {
        var column = new ConnectorTableMetadata.Column("value", type, OptionalInt.of(1), null);
        var metadata = new ConnectorTableMetadata(
                new SchemaTableName("raw", "items"), List.of("value"), List.of(column), properties);
        Optional<ConnectorReadSchemaIdentity> identity = withSchemaIdentity
                ? Optional.of(new ConnectorReadSchemaIdentity(
                        new TableIdentity("TEST", "table-uuid", "file:///items", "schema-1"),
                        "test-field-namespace", List.of(column), FieldIdStability.SELECTED_SOURCE))
                : Optional.empty();
        var declaration = new ConnectorTableReadMetadata(metadata, TableDeclarationEvidence.EXACT);
        // Exact selected snapshot declaration, not a live observation.
        var binding = new ConnectorReadSelection(
                new ConnectorTableHandle() {}, declaration, TableStatistics.UNKNOWN,
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(1), "source-1", identity, capturedVersion,
                identity.map(ignored -> new PhysicalSourceOwner("a".repeat(64))));
        return new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "raw", "items")), Constraint.EMPTY, List.of("value"), Optional.of(binding));
    }

    private static IndexDescriptor descriptor() {
        var column = new ConnectorTableMetadata.Column("value", PangrovaType.BIGINT, OptionalInt.of(1), null);
        return new IndexDescriptor(
                "index-1", "items_value", "lake", "raw", "items", List.of("value"),
                IndexType.BLOOM_FILTER,
                Map.of(IndexDescriptor.SOURCE_SCHEMA_FINGERPRINT_PROPERTY,
                        IndexSchemaFingerprint.of(List.of("value"), List.of(column))),
                IndexState.READY, null, 0, "1", "1", NOW, NOW, "tenant");
    }
}
