package org.pangrova.persistence.indexing.postgresql.metadata;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;

import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import javax.sql.DataSource;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;
import org.pangrova.persistence.catalog.api.exception.MetastoreException;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.pangrova.persistence.indexing.api.metadata.IndexFileSelection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

class JdbcIndexSelectionsTest {
    private static final String OWNER = "mapping-test-owner";
    private static final String BUILDER = "mapping-builder";
    private static final String SPECIAL = "x'); DROP TABLE index_descriptors; -- ,{}\\\"中文";
    private DataSource dataSource;
    private JdbcIndexMetadataStore store;

    @BeforeEach
    void setUp() throws SQLException {
        dataSource = SharedPostgresContainer.migratedDataSource("index_selections");
        store = new JdbcIndexMetadataStore(dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        var source = new QualifiedTableName("catalog", "schema", "table");
        GenerationAuthorityFixtures.provision(dataSource, "tenant", BUILDER,
                DeferredAuthorizationScope.raw(source, Set.of(SPECIAL), source));
    }

    @Test
    void descriptorSelectionsBindLiteralValuesAndPreserveStateAndTenantScope() {
        store.registerIndex(descriptor(SPECIAL, "tenant", IndexState.READY, IndexType.VECTOR));
        store.registerIndex(descriptor("stale", "tenant", IndexState.STALE, IndexType.VECTOR));
        store.registerIndex(descriptor("building", "tenant", IndexState.BUILDING, IndexType.VECTOR));
        store.registerIndex(descriptor("foreign", "other", IndexState.READY, IndexType.VECTOR));
        assertThat(store.findIndexesByIds(List.of(SPECIAL, SPECIAL, "missing"))).containsOnlyKeys(SPECIAL);
        assertThat(store.findIndexesByIds(List.of())).isEmpty();
        assertThat(store.findReadyIndexesForColumns("tenant", "catalog", "schema", "table",
                List.of(SPECIAL), false)).extracting(IndexDescriptor::indexId).containsExactly(SPECIAL);
        assertThat(store.findReadyIndexesForColumns("tenant", "catalog", "schema", "table",
                List.of("missing", SPECIAL, SPECIAL), true)).extracting(IndexDescriptor::indexId)
                .containsExactlyInAnyOrder(SPECIAL, "stale");
        assertThat(store.findReadyIndexesForColumns("tenant", "catalog", "schema", "table",
                List.of(), true)).isEmpty();
        assertThat(store.findIndexesByIds(List.of("building", "foreign"))).hasSize(2);
    }

    @Test
    void mappingsKeepSnapshotAndExactGenerationSelectionWithLiteralPaths() {
        store.registerIndexWithBuildAuthority(descriptor("first", "tenant", IndexState.BUILDING), BUILDER);
        assertThat(new JdbcIndexBuildClaimRepository(dataSource).tryClaim("first", 0, OWNER, Instant.now())).isTrue();
        store.registerIndexWithBuildAuthority(descriptor("second", "tenant", IndexState.BUILDING), BUILDER);
        assertThat(new JdbcIndexBuildClaimRepository(dataSource).tryClaim("second", 0, OWNER, Instant.now())).isTrue();
        store.registerIndexFile(OWNER, mapping("first", SPECIAL, 0, "snap'0"));
        store.registerIndexFile(OWNER, mapping("second", SPECIAL, 0, "snap'0"));
        publish("first", 0);
        publish("second", 0);
        var ready = store.findIndex("first").orElseThrow();
        var stagingAt = ready.updatedAt().plusSeconds(1);
        assertThat(store.beginIndexGeneration(ready.indexId(), 1, "snapshot",
                stagingAt, ready.updatedAt(), ready.state(), ready.generation())).isTrue();
        assertThat(new JdbcIndexBuildClaimRepository(dataSource).tryClaim("first", 1, OWNER, Instant.now())).isTrue();
        store.registerIndexFile(OWNER, mapping("first", SPECIAL, 1, "snap'1"));
        assertThat(store.batchGetIndexArtifacts(
                Map.of("first", new IndexFileSelection(1, "snapshot", "first-source-1")), List.of(SPECIAL))).isEmpty();
        store.publishIndexGeneration(new IndexPublicationRequest("first", "first-source-1", 1, "snapshot",
                "BTREE", new IndexGenerationFormat("pangrova.index-file", 1, 0, "b".repeat(64),
                IndexGenerationFormat.EXACT_SCALAR_SELECTED_SOURCE_WRITER), 1, stagingAt, stagingAt.plusSeconds(1)));
        var artifacts = store.batchGetIndexArtifacts(
                Map.of("first", new IndexFileSelection(1, "snapshot", "first-source-1"),
                        "second", new IndexFileSelection(0, "snapshot", "second-source-0")), List.of(SPECIAL, SPECIAL));
        assertThat(store.batchGetIndexArtifacts(
                Map.of("first", new IndexFileSelection(0, "snapshot", "first-source-0")), List.of(SPECIAL))).isEmpty();
        assertThat(store.batchGetIndexArtifacts(
                Map.of("first", new IndexFileSelection(1, "wrong-snapshot", "first-source-1")), List.of(SPECIAL))).isEmpty();
        assertThat(artifacts.get("first").get(SPECIAL).generation()).isEqualTo(1);
        assertThat(artifacts.get("first").get(SPECIAL).snapshotToken()).isEqualTo("snap'1");
        assertThat(artifacts.get("second").get(SPECIAL).generation()).isZero();
        assertThat(store.batchGetIndexArtifacts(Map.of("first",
                new IndexFileSelection(1, "snap'1", "first-source-1")), List.of(SPECIAL))).isEmpty();
        assertThat(store.batchGetIndexArtifacts(Map.of("first",
                new IndexFileSelection(1, "snapshot", "wrong-source")), List.of(SPECIAL))).isEmpty();
        assertThat(store.batchGetIndexArtifacts(Map.of(), List.of(SPECIAL))).isEmpty();
        assertThat(store.batchGetIndexArtifacts(
                Map.of("first", new IndexFileSelection(0, "snapshot", "first-source-0")), List.of())).isEmpty();
    }

    @Test
    void batchesCountMarkAndCopyOnlySelectedPathsWithoutCrossIndexOrGenerationDeletion() {
        store.registerIndexWithBuildAuthority(descriptor("first", "tenant", IndexState.BUILDING), BUILDER);
        assertThat(new JdbcIndexBuildClaimRepository(dataSource).tryClaim("first", 0, OWNER, Instant.now())).isTrue();
        store.registerIndexWithBuildAuthority(descriptor("second", "tenant", IndexState.BUILDING), BUILDER);
        assertThat(new JdbcIndexBuildClaimRepository(dataSource).tryClaim("second", 0, OWNER, Instant.now())).isTrue();
        List<String> paths = IntStream.range(0, 1005).mapToObj(i -> SPECIAL + i).toList();
        store.batchRegisterIndexFiles(OWNER, paths.stream().map(path -> mapping("first", path, 0, "snapshot")).toList());
        store.registerIndexFile(OWNER, mapping("second", paths.get(0), 0, "snapshot"));
        store.markOrphanedByDataFiles("first", paths.subList(0, 1001));
        assertThat(store.getIndexFileMappings("first").stream().filter(m -> m.lastVerifiedAt() == 0)).hasSize(1001);
        assertThat(store.getIndexFileMappings("second")).allMatch(m -> m.lastVerifiedAt() == 10000);
        var seeded = store.findIndex("first").orElseThrow();
        store.publishIndexGeneration(new IndexPublicationRequest("first", "first-source-0", 0,
                seeded.buildSnapshotId(), seeded.indexType().name(),
                new IndexGenerationFormat("pangrova.index-file", 1, 0, "b".repeat(64), IndexGenerationFormat.EXACT_SCALAR_SELECTED_SOURCE_WRITER),
                1005, seeded.updatedAt(), seeded.updatedAt().plusSeconds(1)));
        var exactSelection = new IndexFileSelection(0, "snapshot", "first-source-0");
        assertThat(store.batchGetIndexArtifacts(Map.of("first", exactSelection), paths).get("first"))
                .hasSize(1005);
        var ready = store.findIndex("first").orElseThrow();
        assertThat(store.beginIndexGeneration(ready.indexId(), 1, "snapshot",
                ready.updatedAt().plusSeconds(1), ready.updatedAt(), ready.state(), ready.generation()))
                .isTrue();
        assertThat(store.copyIndexGenerationMappings("first", 0, 1, paths.subList(0, 1001))).isEqualTo(4);
        assertThat(store.getIndexFileMappings("first").stream().filter(m -> m.generation() == 0)).hasSize(1005);
        assertThat(store.getIndexFileMappings("first").stream().filter(m -> m.generation() == 1))
                .extracting(IndexFileMapping::dataFilePath).containsExactlyInAnyOrderElementsOf(paths.subList(1001, 1005));
        var projectionQueries = new AtomicInteger();
        var projectedReader = new JdbcIndexFileMappingStore(beforeArtifactQuery(projectionQueries::incrementAndGet));
        var projected = projectedReader.getIndexedDataFilePaths("first", 1);
        assertThat(projectionQueries).hasValue(1);
        assertThat(projected).containsExactlyInAnyOrderElementsOf(paths.subList(1001, 1005));
        assertThat(store.getIndexedDataFilePaths("first", 0)).containsExactlyInAnyOrderElementsOf(paths);
        assertThat(store.getIndexedDataFilePaths("second", 0)).containsExactly(paths.get(0));
        assertThat(store.getIndexedDataFilePaths("second", 1)).isEmpty();
        assertThat(store.getIndexedDataFilePaths("first", 8)).isEmpty();
        store.markOrphanedByDataFiles("first", List.of());
    }

    @Test
    void unqualifiedWriterCannotSupplyMappingsEvenWhenTheSelectedIdentityMatches() {
        String id = "unqualified";
        store.registerIndexWithBuildAuthority(descriptor(id, "tenant", IndexState.BUILDING), BUILDER);
        assertThat(new JdbcIndexBuildClaimRepository(dataSource).tryClaim(id, 0, OWNER, Instant.now())).isTrue();
        store.registerIndexFile(OWNER, mapping(id, SPECIAL, 0, "original-object"));
        var format = new IndexGenerationFormat("pangrova.index-file", 1, 0, "b".repeat(64), "unqualified-writer");
        store.publishIndexGeneration(new IndexPublicationRequest(id, "selected", 0, "snapshot", "BTREE",
                format, 1, Instant.EPOCH, Instant.EPOCH.plusSeconds(1)));
        var selection = new IndexFileSelection(0, "snapshot", "selected");
        assertThat(store.batchGetIndexArtifacts(Map.of(id, selection), List.of(SPECIAL))).isEmpty();
        assertThat(store.getIndexedDataFilePaths(id, 0)).containsExactly(SPECIAL);
        assertThat(store.findActiveIndexGeneration(id)).isPresent();
    }

    @Test
    void publicationBetweenBatchesDoesNotMixReadSnapshotsOrDuplicateOverlappingPaths() {
        store.registerIndexWithBuildAuthority(descriptor("idx", "tenant", IndexState.BUILDING), BUILDER);
        var claims = new JdbcIndexBuildClaimRepository(dataSource);
        assertThat(claims.tryClaim("idx", 0, OWNER, Instant.now())).isTrue();
        var paths = IntStream.range(0, 1001).mapToObj(i -> "data-" + i).toList();
        store.batchRegisterIndexFiles(OWNER, paths.stream()
                .map(path -> mapping("idx", path, 0, "original-object")).toList());
        var format = new IndexGenerationFormat("pangrova.index-file", 1, 0, "b".repeat(64), IndexGenerationFormat.EXACT_SCALAR_SELECTED_SOURCE_WRITER);
        store.publishIndexGeneration(new IndexPublicationRequest("idx", "source-0", 0, "snapshot", "BTREE",
                format, paths.size(), Instant.EPOCH, Instant.EPOCH.plusSeconds(1)));
        var ready = store.findIndex("idx").orElseThrow();
        var stagingAt = ready.updatedAt().plusSeconds(1);
        assertThat(store.beginIndexGeneration("idx", 1, "next", stagingAt, ready.updatedAt(),
                ready.state(), ready.generation())).isTrue();
        assertThat(store.copyIndexGenerationMappings("idx", 0, 1, List.of())).isEqualTo(paths.size());

        var queries = new AtomicInteger();
        DataSource reader = beforeArtifactQuery(() -> {
            if (queries.incrementAndGet() == 2) {
                store.publishIndexGeneration(new IndexPublicationRequest("idx", "source-1", 1, "next", "BTREE",
                        format, paths.size(), stagingAt, stagingAt.plusSeconds(1)));
            }
        });
        var selected = Map.of("idx", new IndexFileSelection(0, "snapshot", "source-0"));
        var requested = new java.util.ArrayList<>(paths);
        requested.add(paths.get(0));
        var result = new JdbcIndexFileMappingStore(reader).batchGetIndexArtifacts(selected, requested);
        assertThat(queries).hasValue(2);
        assertThat(result.get("idx")).hasSize(paths.size());
        assertThat(result.get("idx").values()).allMatch(mapping -> mapping.generation() == 0);
        assertThat(store.batchGetIndexArtifacts(selected, paths)).isEmpty();
        assertThat(store.batchGetIndexArtifacts(Map.of("idx", new IndexFileSelection(1, "next", "source-1")),
                paths).get("idx")).hasSize(paths.size()).allSatisfy((path, mapping) -> {
                    assertThat(mapping.generation()).isEqualTo(1);
                    assertThat(mapping.snapshotToken()).isEqualTo("original-object");
                });
    }

    private DataSource beforeArtifactQuery(Runnable action) {
        ClassLoader loader = getClass().getClassLoader();
        return (DataSource) Proxy.newProxyInstance(loader, new Class<?>[]{DataSource.class},
                (proxy, method, args) -> {
                    Object value = invoke(dataSource, method, args);
                    if (!(value instanceof Connection connection)) {
                        return value;
                    }
                    return Proxy.newProxyInstance(loader, new Class<?>[]{Connection.class}, (c, m, a) -> {
                        Object prepared = invoke(connection, m, a);
                        if (!(prepared instanceof java.sql.PreparedStatement statement)) {
                            return prepared;
                        }
                        return Proxy.newProxyInstance(loader, new Class<?>[]{java.sql.PreparedStatement.class},
                                (p, operation, parameters) -> {
                                    if (operation.getName().equals("executeQuery")) {
                                        action.run();
                                    }
                                    return invoke(statement, operation, parameters);
                                });
                    });
                });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preparationFailureFreesArrayAndClosesConnectionWithoutMaskingPrimaryFailure(boolean freeFails) {
        AtomicInteger created = new AtomicInteger();
        AtomicInteger freed = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        DataSource failing = (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{DataSource.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getConnection")) {
                        Connection actual = (Connection) invoke(dataSource, method, args);
                        return failingConnection(actual, created, freed, closed, freeFails);
                    }
                    return invoke(dataSource, method, args);
                });
        var reader = new JdbcIndexDescriptorReadStore(failing);
        MetastoreException failure = catchThrowableOfType(
                () -> reader.findIndexesByIds(List.of(SPECIAL)), MetastoreException.class);
        assertThat(failure).hasRootCauseMessage("prepare failure");
        assertThat(created).hasValue(1);
        assertThat(freed).hasValue(1);
        assertThat(closed).hasValue(1);
        assertThat(failure.getCause().getSuppressed()).hasSize(freeFails ? 1 : 0);
        if (freeFails) {
            assertThat(failure.getCause().getSuppressed()[0]).hasMessage("free failure");
        }
    }

    private Connection failingConnection(Connection actual, AtomicInteger created,
                                         AtomicInteger freed, AtomicInteger closed, boolean freeFails) {
        return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("prepareStatement")) {
                        throw new SQLException("prepare failure");
                    }
                    if (method.getName().equals("close")) {
                        closed.incrementAndGet();
                    }
                    Object result = invoke(actual, method, args);
                    if (method.getName().equals("createArrayOf")) {
                        created.incrementAndGet();
                        return trackedArray((java.sql.Array) result, freed, freeFails);
                    }
                    return result;
                });
    }

    private java.sql.Array trackedArray(java.sql.Array array, AtomicInteger freed, boolean freeFails) {
        return (java.sql.Array) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{java.sql.Array.class},
                (proxy, method, args) -> {
                    Object result = invoke(array, method, args);
                    if (method.getName().equals("free")) {
                        freed.incrementAndGet();
                        if (freeFails) {
                            throw new SQLException("free failure");
                        }
                    }
                    return result;
                });
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    private void publish(String indexId, int generation) {
        var format = new IndexGenerationFormat("pangrova.index-file", 1, 0, "b".repeat(64),
                IndexGenerationFormat.EXACT_SCALAR_SELECTED_SOURCE_WRITER);
        store.publishIndexGeneration(new IndexPublicationRequest(indexId, indexId + "-source-" + generation,
                generation, "snapshot", "BTREE", format, 1, Instant.EPOCH, Instant.EPOCH.plusSeconds(1)));
    }

    private static IndexDescriptor descriptor(String id, String tenant, IndexState state) {
        return descriptor(id, tenant, state, IndexType.BTREE);
    }

    private static IndexDescriptor descriptor(String id, String tenant, IndexState state, IndexType type) {
        return new IndexDescriptor(id, "name-" + id, "catalog", "schema", "table", List.of(SPECIAL),
                type, Map.of(), state, null, 0, "snapshot", "snapshot", Instant.EPOCH, Instant.EPOCH, tenant);
    }

    private static IndexFileMapping mapping(String id, String path, int generation, String snapshot) {
        return new IndexFileMapping(id, path, id + "-artifact-" + generation + path, 10, 256, "a".repeat(64),
                generation, snapshot, 0, Instant.EPOCH, 10000);
    }
}
