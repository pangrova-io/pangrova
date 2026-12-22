package org.pangrova.persistence.indexing.postgresql.metadata;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntent;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectReceipt;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectScope;
import org.pangrova.persistence.indexing.api.enums.ScalarGenerationCoverageState;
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
import java.util.Optional;
import java.util.UUID;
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
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.pangrova.persistence.indexing.api.metadata.IndexFileSelection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

class JdbcIndexSelectionsTest {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(JdbcIndexSelectionsTest.class);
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
                Map.of("first", new IndexFileSelection(1, "snapshot", "first-source-1", IndexType.BTREE)), List.of(SPECIAL))).isEmpty();
        store.publishIndexGeneration(new IndexPublicationRequest("first", "first-source-1", "a".repeat(64), 1, "snapshot",
                "BTREE", IndexGenerationFormat.currentScalar(), 1, stagingAt, stagingAt.plusSeconds(1)));
        var artifacts = store.batchGetIndexArtifacts(
                Map.of("first", new IndexFileSelection(1, "snapshot", "first-source-1", IndexType.BTREE),
                        "second", new IndexFileSelection(0, "snapshot", "second-source-0", IndexType.BTREE)), List.of(SPECIAL, SPECIAL));
        assertThat(store.batchGetIndexArtifacts(
                Map.of("first", new IndexFileSelection(0, "snapshot", "first-source-0", IndexType.BTREE)), List.of(SPECIAL))).isEmpty();
        assertThat(store.batchGetIndexArtifacts(
                Map.of("first", new IndexFileSelection(1, "wrong-snapshot", "first-source-1", IndexType.BTREE)), List.of(SPECIAL))).isEmpty();
        assertThat(artifacts.get("first").get(SPECIAL).generation()).isEqualTo(1);
        assertThat(artifacts.get("first").get(SPECIAL).snapshotToken()).isEqualTo("snap'1");
        assertThat(artifacts.get("second").get(SPECIAL).generation()).isZero();
        assertThat(store.batchGetIndexArtifacts(Map.of("first",
                new IndexFileSelection(1, "snap'1", "first-source-1", IndexType.BTREE)), List.of(SPECIAL))).isEmpty();
        assertThat(store.batchGetIndexArtifacts(Map.of("first",
                new IndexFileSelection(1, "snapshot", "wrong-source", IndexType.BTREE)), List.of(SPECIAL))).isEmpty();
        assertThat(store.batchGetIndexArtifacts(Map.of(), List.of(SPECIAL))).isEmpty();
        assertThat(store.batchGetIndexArtifacts(
                Map.of("first", new IndexFileSelection(0, "snapshot", "first-source-0", IndexType.BTREE)), List.of())).isEmpty();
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
        store.publishIndexGeneration(new IndexPublicationRequest("first", "first-source-0", "a".repeat(64), 0,
                seeded.buildSnapshotId(), seeded.indexType().name(),
                IndexGenerationFormat.currentScalar(),
                1005, seeded.updatedAt(), seeded.updatedAt().plusSeconds(1)));
        var exactSelection = new IndexFileSelection(0, "snapshot", "first-source-0", IndexType.BTREE);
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
    void querySelectsOnlyAnActiveOriginalS3ArtifactOnTheSameDeployment() {
        assertOriginalSelection(StorageType.S3, "s3://bucket/");
    }

    @Test
    void querySelectsOnlyAnActiveOriginalOssArtifactOnTheSameDeployment() {
        assertOriginalSelection(StorageType.OSS, "oss://bucket/");
    }

    private void assertOriginalSelection(StorageType provider, String root) {
        String id = UUID.randomUUID().toString();
        String owner = UUID.randomUUID().toString();
        String data = root + "wh/data.parquet";
        String key = "wh/index/v3/catalog/schema/table/" + id + "/g0/" + owner + "/"
                + org.pangrova.common.crypto.Sha256Digests.sha256Hex(data).substring(0, 32) + ".idx";
        String path = root + key;
        var scope = new ObjectScope("tenant", "catalog", "schema", "original", 2);
        var target = new ExactObjectRevision.Target(provider, "b".repeat(64), key, 256);
        var receipt = new ObjectReceipt(target.acknowledged("first-version"), "a".repeat(64));
        store.registerIndexWithBuildAuthority(descriptor(id, "tenant", IndexState.BUILDING), BUILDER);
        assertThat(new JdbcIndexBuildClaimRepository(dataSource).tryClaim(id, 0, owner, Instant.now())).isTrue();
        var intent = new ScalarArtifactIntent(id, 0, owner, data, path);
        store.beginScalarArtifactWrite(intent);
        store.claimScalarObject(scope, path, target, receipt.sha256());
        store.recordScalarObject(scope, path, receipt);
        store.markScalarArtifactDrained(intent);
        store.registerIndexFile(owner, new IndexFileMapping(id, data, path, 10, 256, receipt.sha256(),
                0, "original-object", 0, Instant.EPOCH, 10000));
        var selected = new IndexFileSelection(0, "snapshot", id + "-source-0", IndexType.BTREE, Optional.of(scope));
        assertThat(store.batchGetIndexArtifacts(Map.of(id, selected), List.of(data))).isEmpty();
        publish(id, 0);
        var result = store.batchGetIndexArtifacts(Map.of(id, selected), List.of(data)).get(id).get(data);
        assertThat(result.originalRevision()).contains(receipt.object());
        assertThat(result.catalogIncarnation()).isEqualTo(scope.incarnation());
        assertThat(result.catalogRevision()).isEqualTo(scope.revision());
        assertThat(store.getIndexFileMappings(id)).allSatisfy(row -> assertThat(row.originalRevision()).isEmpty());
        assertThat(store.batchGetIndexArtifacts(Map.of(id, selected), List.of(data + "-other"))).isEmpty();
        var local = new IndexFileSelection(0, "snapshot", id + "-source-0", IndexType.BTREE);
        assertThat(store.batchGetIndexArtifacts(Map.of(id, local), List.of(data))).isEmpty();
        for (var wrong : List.of(new ObjectScope("other", "catalog", "schema", "original", 2),
                new ObjectScope("tenant", "catalog", "schema", "replacement", 2),
                new ObjectScope("tenant", "catalog", "schema", "original", 3))) {
            var denied = new IndexFileSelection(0, "snapshot", id + "-source-0", IndexType.BTREE, Optional.of(wrong));
            assertThat(store.batchGetIndexArtifacts(Map.of(id, denied), List.of(data))).isEmpty();
        }
        store.dropIndex(id, Instant.EPOCH.plusSeconds(2));
        assertThat(store.batchGetIndexArtifacts(Map.of(id, selected), List.of(data))).isEmpty();
    }

    @Test
    void unqualifiedWriterCannotSupplyMappingsEvenWhenTheSelectedIdentityMatches() {
        String id = "unqualified";
        store.registerIndexWithBuildAuthority(descriptor(id, "tenant", IndexState.BUILDING), BUILDER);
        assertThat(new JdbcIndexBuildClaimRepository(dataSource).tryClaim(id, 0, OWNER, Instant.now())).isTrue();
        store.registerIndexFile(OWNER, mapping(id, SPECIAL, 0, "original-object"));
        var format = new IndexGenerationFormat("pangrova.index-file", 1, 0, "b".repeat(64), "unqualified-writer");
        store.publishIndexGeneration(new IndexPublicationRequest(id, "selected", "a".repeat(64), 0,
                "snapshot", "BTREE", IndexGenerationFormat.currentScalar(), 1,
                Instant.EPOCH, Instant.EPOCH.plusSeconds(1)));
        rewriteHistoricalManifest(id, "BTREE", format);
        var selection = new IndexFileSelection(0, "snapshot", "selected", IndexType.BTREE);
        assertThat(store.batchGetIndexArtifacts(Map.of(id, selection), List.of(SPECIAL))).isEmpty();
        assertThat(store.getIndexedDataFilePaths(id, 0)).containsExactly(SPECIAL);
        assertThat(store.findActiveIndexGeneration(id)).isPresent();
    }

    @Test
    void sameWriterDoesNotQualifyAnotherEnvelopeOrArtifactType() {
        var current = IndexGenerationFormat.currentScalar();
        var formats = List.of(
                new IndexGenerationFormat("unknown-format", current.majorVersion(), current.minorVersion(),
                        current.schemaSha256(), current.writerBuildId()),
                new IndexGenerationFormat(current.formatId(), current.majorVersion() + 1, current.minorVersion(),
                        current.schemaSha256(), current.writerBuildId()),
                new IndexGenerationFormat(current.formatId(), current.majorVersion(), current.minorVersion() + 1,
                        current.schemaSha256(), current.writerBuildId()),
                new IndexGenerationFormat(current.formatId(), current.majorVersion(), current.minorVersion(),
                        "b".repeat(64), current.writerBuildId()),
                current);
        for (int i = 0; i < formats.size(); i++) {
            String id = "other-envelope-" + i;
            var descriptor = descriptor(id, "tenant", IndexState.BUILDING);
            store.registerIndexWithBuildAuthority(descriptor, BUILDER);
            assertThat(new JdbcIndexBuildClaimRepository(dataSource).tryClaim(id, 0, OWNER, Instant.now())).isTrue();
            store.registerIndexFile(OWNER, mapping(id, "actual-data", 0, "original-object"));
            String artifact = i == formats.size() - 1 ? "HASH" : "BTREE";
            store.publishIndexGeneration(new IndexPublicationRequest(id, "selected", "a".repeat(64), 0,
                    "snapshot", "BTREE", current, 1, Instant.EPOCH, Instant.EPOCH.plusSeconds(1)));
            rewriteHistoricalManifest(id, artifact, formats.get(i));
            var publication = store.findActiveIndexGeneration(id).orElseThrow();
            assertThat(store.batchGetIndexArtifacts(Map.of(id,
                    new IndexFileSelection(0, "snapshot", "selected", IndexType.BTREE)), List.of("actual-data")))
                    .isEmpty();
            assertThat(store.findPublishedIndexCandidates("tenant", "catalog", "schema", "table",
                    "snapshot", List.of(SPECIAL))).isEmpty();
            // Rejected query eligibility does not remove any prior publication or mapping.
            assertThat(store.findActiveIndexGeneration(id)).contains(publication);
            assertThat(store.getIndexedDataFilePaths(id, 0)).containsExactly("actual-data");
        }
    }

    @Test
    void scalarMetadataProofStreamsCanonicalOrderAndPreservesJavaUnicodeTranscript() throws Exception {
        var paths = IntStream.range(0, 4097).mapToObj(i -> "data-" + i).toList();
        var ordinary = publishCoverageFixture("metadata-common", paths);
        var queries = new AtomicInteger();
        var reader = new JdbcIndexMetadataStore(beforeArtifactQuery(queries::incrementAndGet),
                TableWriteAuthorityFixture.create()::requireCurrent);
        var proof = reader.inspectScalarGeneration(ordinary);
        assertThat(queries).hasValue(2); // exact ACTIVE + streaming mapping cursor
        assertThat(proof.state()).isEqualTo(ScalarGenerationCoverageState.VERIFIED);
        assertThat(proof.indexedRows().orElseThrow()).hasSize(paths.size());
        assertThat(proof.indexedRows().orElseThrow().keySet()).containsExactlyInAnyOrderElementsOf(paths);
        assertThat(proof.verifiesExactCoverage(proof.indexedRows().orElseThrow())).isTrue();
        var differentRows = new java.util.HashMap<>(proof.indexedRows().orElseThrow());
        differentRows.put(paths.get(0), 11L);
        assertThat(proof.verifiesExactCoverage(differentRows)).isFalse();
        assertThat(ordinary.manifestSha256()).isEqualTo(canonicalDigest(ordinary,
                store.getIndexFileMappings(ordinary.indexId())));

        var unicode = publishCoverageFixture("metadata-unicode", List.of("data-\uE000", "data-\uD835\uDC00"));
        queries.set(0);
        var unicodeProof = reader.inspectScalarGeneration(unicode);
        assertThat(queries).hasValue(3); // C order inversion takes exact Java sorted fallback
        assertThat(unicodeProof.state()).isEqualTo(ScalarGenerationCoverageState.VERIFIED);
        assertThat(unicode.manifestSha256()).isEqualTo(canonicalDigest(unicode,
                store.getIndexFileMappings(unicode.indexId())));
        measureMetadataRead(ordinary, paths);
        verifyInconsistentMetadata(ordinary, paths.get(0));
        verifyUnqualifiedHeader(ordinary, paths);
    }

    private void verifyUnqualifiedHeader(IndexGenerationManifest original, List<String> paths) throws SQLException {
        try (var connection = dataSource.getConnection();
             var update = connection.prepareStatement(
                     "UPDATE index_generation_manifests SET scalar_source_authority_sha256=? WHERE index_id=?")) {
            update.setString(1, "c".repeat(64));
            update.setString(2, original.indexId());
            assertThat(update.executeUpdate()).isOne();
        }
        var observed = store.findActiveIndexGeneration(original.indexId()).orElseThrow();
        var proof = store.inspectScalarGeneration(observed);
        assertThat(proof.state()).isEqualTo(ScalarGenerationCoverageState.INCONSISTENT);
        assertThat(proof.indexedRows()).isEmpty();
        assertThat(store.batchGetIndexArtifacts(Map.of(observed.indexId(),
                new IndexFileSelection(observed.generation(), observed.sourceSnapshot(),
                        observed.sourceId(), IndexType.BTREE)), paths.subList(0, 1001))).isEmpty();
        assertThat(store.findPublishedIndexCandidates("tenant", "catalog", "schema", "table",
                observed.sourceSnapshot(), List.of(SPECIAL))).extracting(candidate -> candidate.descriptor().indexId())
                .doesNotContain(original.indexId());
        assertThat(store.getIndexedDataFilePaths(original.indexId(), original.generation())).containsAll(paths);
    }

    private IndexGenerationManifest publishCoverageFixture(String id, List<String> paths) {
        var descriptor = descriptor(id, "tenant", IndexState.BUILDING);
        store.registerIndexWithBuildAuthority(descriptor, BUILDER);
        assertThat(new JdbcIndexBuildClaimRepository(dataSource).tryClaim(id, 0, OWNER, Instant.now())).isTrue();
        store.batchRegisterIndexFiles(OWNER, paths.stream()
                .map(path -> mapping(id, path, 0, "original-object")).toList());
        return store.publishIndexGeneration(new IndexPublicationRequest(id, id + "-source", "a".repeat(64), 0, "snapshot",
                "BTREE", IndexGenerationFormat.currentScalar(), paths.size(), Instant.EPOCH,
                Instant.EPOCH.plusSeconds(1)));
    }

    private static String canonicalDigest(IndexGenerationManifest manifest, List<IndexFileMapping> mappings)
            throws Exception {
        // Independent canonical byte oracle: the source authority and full
        // manifest hash the same framed header, without production accumulator calls.
        var digest = java.security.MessageDigest.getInstance("SHA-256");
        var headerDigest = java.security.MessageDigest.getInstance("SHA-256");
        java.util.function.Consumer<String> frame = value -> {
            byte[] bytes = value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            digest.update(java.nio.ByteBuffer.allocate(4).putInt(bytes.length).array());
            digest.update(bytes);
        };
        var authority = manifest.scalarSourceAuthority().orElseThrow();
        for (String value : List.of(manifest.indexId(), manifest.sourceId(), authority.ownerIdentity(),
                Integer.toString(manifest.generation()), manifest.sourceSnapshot(), manifest.artifactType(),
                manifest.format().formatId(), Integer.toString(manifest.format().majorVersion()),
                Integer.toString(manifest.format().minorVersion()), manifest.format().schemaSha256(),
                manifest.format().writerBuildId())) {
            frame.accept(value);
            byte[] bytes = value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            headerDigest.update(java.nio.ByteBuffer.allocate(4).putInt(bytes.length).array());
            headerDigest.update(bytes);
        }
        assertThat(authority.headerSha256()).isEqualTo(java.util.HexFormat.of().formatHex(headerDigest.digest()));
        mappings.stream().sorted(java.util.Comparator.comparing(IndexFileMapping::dataFilePath)).forEach(mapping -> {
            for (String value : List.of(mapping.dataFilePath(), mapping.indexFilePath(), mapping.checksum(),
                    Long.toString(mapping.rowCount()), Long.toString(mapping.indexSizeBytes()),
                    mapping.snapshotToken(), Long.toString(mapping.sequenceNum()))) {
                frame.accept(value);
            }
        });
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    private void measureMetadataRead(IndexGenerationManifest manifest, List<String> paths) {
        // Same real database and memberships; report cost without a timing assertion.
        var clock = java.lang.management.ManagementFactory.getThreadMXBean();
        long oldCpu = 0;
        long proofCpu = 0;
        long oldWall = 0;
        long proofWall = 0;
        for (int round = 0; round < 6; round++) {
            long cpu = clock.getCurrentThreadCpuTime();
            long wall = System.nanoTime();
            var old = store.getIndexedDataFilePaths(manifest.indexId(), manifest.generation());
            long elapsed = System.nanoTime() - wall;
            long cpuElapsed = clock.getCurrentThreadCpuTime() - cpu;
            assertThat(old).hasSize(paths.size());
            if (round > 0) {
                oldWall += elapsed;
                oldCpu += cpuElapsed;
            }
            cpu = clock.getCurrentThreadCpuTime();
            wall = System.nanoTime();
            var proof = store.inspectScalarGeneration(manifest);
            elapsed = System.nanoTime() - wall;
            cpuElapsed = clock.getCurrentThreadCpuTime() - cpu;
            assertThat(proof.state()).isEqualTo(ScalarGenerationCoverageState.VERIFIED);
            assertThat(proof.indexedRows().orElseThrow()).hasSize(paths.size());
            if (round > 0) {
                proofWall += elapsed;
                proofCpu += cpuElapsed;
            }
        }
        LOG.info("event=scalar_metadata_read paths={} rounds=5 pathOnlyWallNs={} pathOnlyCpuNs={} "
                        + "proofWallNs={} proofCpuNs={}",
                paths.size(), oldWall, oldCpu, proofWall, proofCpu);
    }

    private void verifyInconsistentMetadata(IndexGenerationManifest original, String path) throws SQLException {
        try (var connection = dataSource.getConnection();
             var aggregate = connection.prepareStatement(
                     "UPDATE index_generation_manifests SET row_count=row_count+1 WHERE index_id=?");
             var restore = connection.prepareStatement(
                     "UPDATE index_generation_manifests SET row_count=? WHERE index_id=?");
             var member = connection.prepareStatement(
                     "UPDATE index_file_mappings SET snapshot_token=? WHERE index_id=? AND data_file_path=?")) {
            aggregate.setString(1, original.indexId());
            assertThat(aggregate.executeUpdate()).isEqualTo(1);
            var altered = store.findActiveIndexGeneration(original.indexId()).orElseThrow();
            assertThat(store.inspectScalarGeneration(original).state())
                    .isEqualTo(ScalarGenerationCoverageState.OBSERVATION_CHANGED);
            var inconsistent = store.inspectScalarGeneration(altered);
            assertThat(inconsistent.state()).isEqualTo(ScalarGenerationCoverageState.INCONSISTENT);
            assertThat(inconsistent.indexedRows().orElseThrow()).hasSize(Math.toIntExact(original.objectCount()));
            restore.setLong(1, original.rowCount());
            restore.setString(2, original.indexId());
            assertThat(restore.executeUpdate()).isEqualTo(1);
            // Test-owned metadata transcript change, while path/counts and files remain.
            member.setString(1, "different-member-token");
            member.setString(2, original.indexId());
            member.setString(3, path);
            assertThat(member.executeUpdate()).isEqualTo(1);
            var changedMember = store.inspectScalarGeneration(original);
            assertThat(changedMember.state()).isEqualTo(ScalarGenerationCoverageState.INCONSISTENT);
            assertThat(changedMember.indexedRows().orElseThrow()).hasSize(Math.toIntExact(original.objectCount()));
        }
    }

    @Test
    void scalarMetadataProofUsesOneRepeatableReadPublication() {
        var paths = IntStream.range(0, 1001).mapToObj(i -> "data-" + i).toList();
        var old = publishCoverageFixture("metadata-race", paths);
        var ready = store.findIndex(old.indexId()).orElseThrow();
        var stagingAt = ready.updatedAt().plusSeconds(1);
        assertThat(store.beginIndexGeneration(old.indexId(), 1, "next", stagingAt, ready.updatedAt(),
                ready.state(), ready.generation())).isTrue();
        assertThat(store.copyIndexGenerationMappings(old.indexId(), 0, 1, List.of())).isEqualTo(paths.size());
        var queries = new AtomicInteger();
        var reader = new JdbcIndexMetadataStore(beforeArtifactQuery(() -> {
            if (queries.incrementAndGet() == 2) {
                store.publishIndexGeneration(new IndexPublicationRequest(old.indexId(), "next-source", "a".repeat(64), 1, "next",
                        "BTREE", IndexGenerationFormat.currentScalar(), paths.size(), stagingAt, stagingAt.plusSeconds(1)));
            }
        }), TableWriteAuthorityFixture.create()::requireCurrent);
        var proof = reader.inspectScalarGeneration(old);
        assertThat(queries).hasValue(2);
        assertThat(proof.state()).isEqualTo(ScalarGenerationCoverageState.VERIFIED);
        assertThat(proof.indexedRows().orElseThrow()).hasSize(paths.size());
        assertThat(store.inspectScalarGeneration(old).state())
                .isEqualTo(ScalarGenerationCoverageState.OBSERVATION_CHANGED);
        var next = store.findActiveIndexGeneration(old.indexId()).orElseThrow();
        assertThat(next.generation()).isEqualTo(1);
        assertThat(store.inspectScalarGeneration(next).state()).isEqualTo(ScalarGenerationCoverageState.VERIFIED);
    }

    @Test
    void publicationBetweenBatchesDoesNotMixReadSnapshotsOrDuplicateOverlappingPaths() {
        store.registerIndexWithBuildAuthority(descriptor("idx", "tenant", IndexState.BUILDING), BUILDER);
        var claims = new JdbcIndexBuildClaimRepository(dataSource);
        assertThat(claims.tryClaim("idx", 0, OWNER, Instant.now())).isTrue();
        var paths = IntStream.range(0, 1001).mapToObj(i -> "data-" + i).toList();
        store.batchRegisterIndexFiles(OWNER, paths.stream()
                .map(path -> mapping("idx", path, 0, "original-object")).toList());
        var format = IndexGenerationFormat.currentScalar();
        store.publishIndexGeneration(new IndexPublicationRequest("idx", "source-0", "a".repeat(64), 0, "snapshot", "BTREE",
                format, paths.size(), Instant.EPOCH, Instant.EPOCH.plusSeconds(1)));
        var ready = store.findIndex("idx").orElseThrow();
        var stagingAt = ready.updatedAt().plusSeconds(1);
        assertThat(store.beginIndexGeneration("idx", 1, "next", stagingAt, ready.updatedAt(),
                ready.state(), ready.generation())).isTrue();
        assertThat(store.copyIndexGenerationMappings("idx", 0, 1, List.of())).isEqualTo(paths.size());

        var queries = new AtomicInteger();
        DataSource reader = beforeArtifactQuery(() -> {
            if (queries.incrementAndGet() == 2) {
                store.publishIndexGeneration(new IndexPublicationRequest("idx", "source-1", "a".repeat(64), 1, "next", "BTREE",
                        format, paths.size(), stagingAt, stagingAt.plusSeconds(1)));
            }
        });
        var selected = Map.of("idx", new IndexFileSelection(0, "snapshot", "source-0", IndexType.BTREE));
        var requested = new java.util.ArrayList<>(paths);
        requested.add(paths.get(0));
        var result = new JdbcIndexFileMappingStore(reader).batchGetIndexArtifacts(selected, requested);
        assertThat(queries).hasValue(2);
        assertThat(result.get("idx")).hasSize(paths.size());
        assertThat(result.get("idx").values()).allMatch(mapping -> mapping.generation() == 0);
        assertThat(store.batchGetIndexArtifacts(selected, paths)).isEmpty();
        assertThat(store.batchGetIndexArtifacts(Map.of("idx", new IndexFileSelection(1, "next", "source-1", IndexType.BTREE)),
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

    /** Simulates historical/unqualified metadata; production no longer admits an old semantic writer. */
    private void rewriteHistoricalManifest(String indexId, String artifactType, IndexGenerationFormat format) {
        boolean ownerQualified = IndexGenerationFormat.EXACT_SCALAR_SOURCE_OWNER_WRITER.equals(format.writerBuildId());
        try (var connection = dataSource.getConnection(); var update = connection.prepareStatement("""
                UPDATE index_generation_manifests SET artifact_type=?,format_id=?,format_major=?,format_minor=?,
                    schema_sha256=?,writer_build_id=?,
                    scalar_source_owner_identity=CASE WHEN ? THEN scalar_source_owner_identity ELSE NULL END,
                    scalar_source_authority_sha256=CASE WHEN ? THEN scalar_source_authority_sha256 ELSE NULL END
                WHERE index_id=? AND generation=0
                """)) {
            update.setString(1, artifactType);
            update.setString(2, format.formatId());
            update.setInt(3, format.majorVersion());
            update.setInt(4, format.minorVersion());
            update.setString(5, format.schemaSha256());
            update.setString(6, format.writerBuildId());
            update.setBoolean(7, ownerQualified);
            update.setBoolean(8, ownerQualified);
            update.setString(9, indexId);
            assertThat(update.executeUpdate()).isOne();
        } catch (SQLException failure) {
            throw new AssertionError("Historical publication fixture failed", failure);
        }
    }

    private void publish(String indexId, int generation) {
        var format = IndexGenerationFormat.currentScalar();
        store.publishIndexGeneration(new IndexPublicationRequest(indexId, indexId + "-source-" + generation, "a".repeat(64),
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
