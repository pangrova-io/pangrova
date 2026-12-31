package org.pangrova.testing.integration.e2e.speculation;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.ipc.ScanOptions;
import com.lancedb.lance.schema.LanceField;
import org.apache.arrow.memory.RootAllocator;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import software.amazon.awssdk.services.s3.S3Client;

import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;

/** Independent SDK readback of exact Meta-accepted originals; never reconstructs an authority from table names. */
final class PublishedLanceSchemaOracle {
    private PublishedLanceSchemaOracle() {}

    static void verify(IndependentLocalProcesses processes, String catalog, long before, S3Client s3, Path root)
            throws Exception {
        var original = read(processes, catalog, before, s3, root, List.of("id", "score", "payload"));
        var renamed = read(processes, catalog, before + 1, s3, root, List.of("id", "points", "payload"));
        var dropped = read(processes, catalog, before + 2, s3, root, List.of("id", "points"));
        var added = read(processes, catalog, before + 3, s3, root, List.of("id", "points", "quality"));
        var names = List.of("id", "points", "quality");
        var appended = read(processes, catalog, before + 4, s3, root, names, true);
        assertThat(appended).isEqualTo(added);
        assertThat(renamed).isEqualTo(original);
        assertThat(dropped).isEqualTo(original.subList(0, 2));
        assertThat(added.subList(0, 2)).isEqualTo(dropped);
        assertThat(added.get(2)).isGreaterThan(java.util.Collections.max(original));
    }

    private record Identity(long stable, long address) {}

    static void verifyWidening(IndependentLocalProcesses processes, String catalog, long original, S3Client s3,
            Path parent) throws Exception {
        var identities = new java.util.HashMap<Long, Identity>();
        List<Integer> oldIds = List.of();
        List<Integer> newIds = List.of();
        for (int offset = 0; offset <= 2; offset++) {
            long version = original + offset;
            var root = Files.createDirectory(parent.resolve(Long.toString(version)));
            copySnapshot(processes, catalog, "records", version, s3, root);
            try (var allocator = new RootAllocator(32L << 20);
                    var dataset = Dataset.open(allocator, root.toString(),
                            new ReadOptions.Builder().setVersion(Math.toIntExact(version)).build());
                    var scan = dataset.newScan(new ScanOptions.Builder().columns(List.of("id", "score"))
                            .withRowId(true).withRowAddress(true).batchSize(2).build());
                    var batches = scan.scanBatches()) {
                assertThat(dataset.version()).isEqualTo(version);
                var fields = dataset.getLanceSchema().fields();
                assertThat(fields).extracting(LanceField::getName).containsExactly("id", "score");
                var ids = fields.stream().map(LanceField::getId).toList();
                if (offset == 0) {
                    oldIds = ids;
                } else if (offset == 1) {
                    newIds = ids;
                    assertThat(ids.get(0)).isEqualTo(oldIds.get(0));
                    assertThat(ids.get(1)).isGreaterThan(java.util.Collections.max(oldIds));
                } else {
                    assertThat(ids).isEqualTo(newIds);
                }
                var seen = new java.util.HashSet<Long>();
                while (batches.loadNextBatch()) {
                    var batch = batches.getVectorSchemaRoot();
                    var scores = batch.getVector("score");
                    assertThat(scores.getField().getType()).isEqualTo(
                            new org.apache.arrow.vector.types.pojo.ArrowType.Int(offset == 0 ? 32 : 64, true));
                    for (int row = 0; row < batch.getRowCount(); row++) {
                        var key = (Long) batch.getVector("id").getObject(row);
                        assertThat(seen.add(key)).isTrue();
                        var identity = new Identity((Long) batch.getVector("_rowid").getObject(row),
                                (Long) batch.getVector("_rowaddr").getObject(row));
                        if (offset == 0 || key == 4L) {
                            assertThat(identities.values()).doesNotContain(identity);
                            assertThat(identities.put(key, identity)).isNull();
                        } else {
                            assertThat(identity).isEqualTo(identities.get(key));
                        }
                        if (key == 2L) {
                            assertThat(scores.isNull(row)).isTrue();
                        } else {
                            long value = ((Number) scores.getObject(row)).longValue();
                            long expected = key == 1L ? -2147483647L : key == 3L ? 2147483647L : 4294967297L;
                            assertThat(value).isEqualTo(expected);
                        }
                    }
                }
                assertThat(seen).containsExactlyInAnyOrderElementsOf(
                        offset == 2 ? List.of(1L, 2L, 3L, 4L) : List.of(1L, 2L, 3L));
            }
        }
        assertThat(identities.values()).extracting(Identity::stable).doesNotHaveDuplicates();
        assertThat(identities.values()).extracting(Identity::address).doesNotHaveDuplicates();
    }

    record BtreeSnapshot(Path manifest, LanceBtreeRowsOracle.Snapshot contents) {
        Map<Long, LanceBtreeRowsOracle.Row> rows() { return contents.rows(); }

        long address(long key) {
            var address = contents.addresses().get(key);
            if (address == null) throw new IllegalArgumentException("Missing physical BTree probe key: " + key);
            return address;
        }
    }

    static BtreeSnapshot observeBtree(IndependentLocalProcesses processes, String catalog, long version,
            S3Client s3, Path parent, boolean indexed, Map<Long, Long> expectedScores, long probeId)
            throws Exception {
        return observeBtree(processes, catalog, version, s3, parent, indexed ? 1 : 0, expectedScores, probeId);
    }

    static BtreeSnapshot observeBtree(IndependentLocalProcesses processes, String catalog, long version,
            S3Client s3, Path parent, int segments, Map<Long, Long> expectedScores, long probeId) throws Exception {
        long probeScore = Objects.requireNonNull(expectedScores.get(probeId), "BTree probe must select a known row");
        var root = Files.createDirectory(parent.resolve(Long.toString(version)));
        copySnapshot(processes, catalog, "records", version, s3, root);
        var observed = LanceBtreeRowsOracle.readSnapshot(root, version, expectedScores);
        // Java SDK 0.39 does not enumerate the Lance 15 scalar index. Check both generations
        // with the pinned independent SDK, including fragment coverage and the executed predicate.
        var python = System.getProperty("pangrova.e2e.lance.python", "python3");
        var report = parent.resolve("btree-" + version + ".log");
        var process = new ProcessBuilder(python, "-I", "-c", """
                import lance, sys
                assert lance.__version__ == "15.0.0"
                ds = lance.dataset(sys.argv[1])
                assert ds.version == int(sys.argv[2])
                segments = int(sys.argv[3])
                indexed = segments > 0
                indices = ds.list_indices()
                assert len(indices) == segments, indices
                if indexed:
                    assert len({str(index["uuid"]) for index in indices}) == segments
                    covered = set()
                    for index in indices:
                        assert (index["name"], index["type"], index["fields"]) == ("by_id", "BTree", ["id"]), index
                        ids = set(index["fragment_ids"])
                        assert ids and not covered.intersection(ids)
                        covered.update(ids)
                        if segments == 3:
                            assert len(ids) == 1
                            print("BTREE_SEGMENT", index["uuid"], next(iter(ids)))
                    assert covered == {f.fragment_id for f in ds.get_fragments()}
                if segments == 3:
                    for key, score in [(1, 10), (3, 30), (5, 50), (6, None)]:
                        probe = ds.scanner(columns=["score"], filter=f"id = {key}")
                        assert "ScalarIndexQuery:" in probe.explain_plan(True)
                        assert probe.to_table().to_pylist() == ([] if score is None else [{"score": score}])
                probe_id, probe_score = int(sys.argv[4]), int(sys.argv[5])
                scan = ds.scanner(columns=["score"], filter=f"id = {probe_id}")
                plan = scan.explain_plan(True)
                assert ("ScalarIndexQuery:" in plan) == indexed, plan
                assert scan.to_table().to_pylist() == [{"score": probe_score}]
                print("BTREE_FRAGMENT_COUNT", len(ds.get_fragments()))
                print("Lance SDK", lance.__version__, plan)
                """, root.toString(), Long.toString(version), Integer.toString(segments),
                Long.toString(probeId), Long.toString(probeScore))
                .redirectErrorStream(true).redirectOutput(report.toFile()).start();
        return new BtreeSnapshot(checkedManifest(root, report, process, segments > 0), observed);
    }

    /** Compare the transaction embedded by Lance 15 with the historical SDK's own physical index roster. */
    static void verifyBtreeRetirement(IndependentLocalProcesses processes, String catalog, long indexed,
            S3Client s3, Path parent, String remapped) throws Exception {
        var python = System.getProperty("pangrova.e2e.lance.python", "python3");
        var report = parent.resolve("retired-" + indexed + ".log");
        var before = parent.resolve(Long.toString(indexed));
        var successor = parent.resolve(Long.toString(indexed + 1));
        copySnapshot(processes, catalog, "records", indexed, s3, before);
        copySnapshot(processes, catalog, "records", indexed + 1, s3, successor);
        var process = new ProcessBuilder(python, "-I", "-c", """
                import json, lance, sys
                assert lance.__version__ == "15.0.0"
                before, after = lance.dataset(sys.argv[1]), lance.dataset(sys.argv[2])
                assert after.version == before.version + 1 and not after.list_indices()
                tx = after.read_transaction(after.version)
                assert isinstance(tx.operation, lance.LanceOperation.Update) and tx.read_version == before.version
                status = json.loads(tx.transaction_properties["pangrova.invalidated_index"])
                if sys.argv[3]:
                    segment, = before.list_indices()
                    assert str(segment["uuid"]) == sys.argv[3] == status["uuid"]
                    assert "segments" not in status
                else:
                    expected = []
                    for index in before.list_indices():
                        fragment, = index["fragment_ids"]
                        expected.append({"uuid": str(index["uuid"]), "fragment": fragment})
                    assert len(expected) == 3 and "uuid" not in status
                    assert status["segments"] == sorted(expected, key=lambda entry: entry["uuid"])
                assert status["type"] == "BTREE" and status["status"] == "INVALIDATED"
                assert status["field"] == "id" and status["name"] == "by_id"
                assert status["coveredRows"] == 0 and status["indexedSnapshot"] == before.version
                print("Lance SDK", lance.__version__, tx.uuid, status)
                """, before.toString(), successor.toString(), remapped)
                .redirectErrorStream(true).redirectOutput(report.toFile()).start();
        checkedManifest(successor, report, process, false);
    }

    static Path verifySearch(IndependentLocalProcesses processes, String catalog, long version, S3Client s3,
            Path parent, int dimensions, boolean indexed) throws Exception {
        var root = Files.createDirectory(parent.resolve(Long.toString(version)));
        copySnapshot(processes, catalog, "records", version, s3, root);
        var python = System.getProperty("pangrova.e2e.lance.python", "python3");
        var report = parent.resolve("search-" + version + ".log");
        var process = new ProcessBuilder(python, "-I", "-c", """
                import lance, sys
                assert lance.__version__ == "15.0.0"
                ds = lance.dataset(sys.argv[1])
                assert ds.version == int(sys.argv[2])
                width, indexed = int(sys.argv[3]), sys.argv[4] == "true"
                vector = width > 0
                field = "embedding" if vector else "body"
                expected = {i: ([float(i)] + [0.] * (width - 1) if vector else
                                ("rarebird" if i == 2 else "common")) for i in range(1, 17)}
                rows = ds.to_table().to_pylist()
                assert len(rows) == len(expected) and {r["id"]: r[field] for r in rows} == expected, rows
                indices = ds.list_indices()
                assert len(indices) == int(indexed), indices
                if indexed:
                    index, = indices
                    assert index["name"] == "by_field" and index["fields"] == [field], index
                    assert index["type"] == ("IVF_FLAT" if vector else "Inverted"), index
                    assert set(index["fragment_ids"]) == {f.fragment_id for f in ds.get_fragments()}
                    if vector:
                        scan = ds.scanner(columns=["id", "_distance"],
                            nearest={"column":field, "q":expected[2], "k":1, "nprobes":1})
                    else:
                        scan = ds.scanner(columns=["id", "_score"],
                            full_text_query={"query":"rarebird", "columns":[field]}, limit=1)
                    plan = scan.explain_plan(True)
                    assert ("ANNSubIndex: name=by_field" if vector else "MatchQuery: column=body") in plan, plan
                    hit, = scan.to_table().to_pylist()
                    assert hit["id"] == 2 and (hit["_distance"] == 0 if vector else hit["_score"] > 0), hit
                    print("Lance SDK", lance.__version__, index, plan, hit)
                    print("score=" + str(hit["_distance" if vector else "_score"]))
                """, root.toString(), Long.toString(version), Integer.toString(dimensions), Boolean.toString(indexed))
                .redirectErrorStream(true).redirectOutput(report.toFile()).start();
        return checkedManifest(root, report, process, indexed);
    }

    private static Path checkedManifest(Path root, Path report, Process process, boolean indexed) throws Exception {
        try {
            assertThat(process.waitFor(60, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            var evidence = Files.readString(report);
            assertThat(process.exitValue()).as("%s", evidence).isZero();
            org.slf4j.LoggerFactory.getLogger(PublishedLanceSchemaOracle.class).info("{}", evidence);
        } finally {
            if (process.isAlive()) process.destroyForcibly().waitFor();
        }
        if (indexed) {
            try (var paths = Files.walk(root.resolve("_indices"))) {
                assertThat(paths.filter(Files::isRegularFile).count()).isPositive();
            }
        }
        try (var manifests = Files.list(root.resolve("_versions"))) {
            var files = manifests.toList();
            assertThat(files).hasSize(1);
            return files.get(0);
        }
    }

    /**
     * Verify the original retained input is exactly the committed write's admitted media and that the
     * original Meta query/owner has drained its source hold. No local PG pin table exists anymore.
     */
    static void verifyOriginalMediaHold(IndependentLocalProcesses processes, String catalog, String schema,
            String table, String parentFingerprint, String execution) throws Exception {
        var admission = OriginalBlobAdmissionEvidence.read(processes, execution);
        assertThat(admission.receipt().state())
                .isEqualTo(org.pangrova.persistence.query.api.enums.WriteCommitState.COMMITTED);
        var write = org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(admission.writeOutputBinding()).getLance();
        var media = write.getOriginalInputAllocation().getRetainedMedia();
        assertThat(media.hasSelection()).isTrue();
        assertThat(write.getBaseSnapshot().getMembershipId()).isEqualTo(parentFingerprint);
        assertThat(media.getPayload().getRelativePath()).isNotBlank();
        if (media.getSelection().getClosureProfileValue() == 2) {
            assertThat(media.getSelection().getMemberProofsList()).allMatch(proof -> proof.getRole() == 3);
            var descriptor = media.getOriginalPlan().getBlobDescriptor();
            if (descriptor.getPlacement() == org.pangrova.protocol.v2.LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE) {
                assertThat(media.hasPayloadMemberProof()).isFalse();
                assertThat(media.getSelection().getDescriptorObjectsList()).contains(media.getPayload());
            } else {
                assertThat(media.hasPayloadMemberProof()).isTrue();
                assertThat(media.getPayloadMemberProof().getRole()).isEqualTo(4);
                assertThat(media.getPayloadMemberProof().getRelativePath())
                        .isEqualTo(media.getPayload().getRelativePath());
            }
        }
        var scope = org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec
                .decode(admission.authorizationScope());
        assertThat(scope.permissions()).anyMatch(permission ->
                permission.privilege() == org.pangrova.security.api.enums.Privilege.INSERT);
        assertThat(scope.permissions()).anyMatch(permission ->
                permission.readMode() == org.pangrova.security.api.enums.AuthorizedReadMode.RAW_READ
                && permission.privilege() == org.pangrova.security.api.enums.Privilege.SELECT
                && permission.columns().equals(java.util.Set.of("payload")));
        var progress = processes.originalWriteProgress(execution);
        assertThat(progress.phase())
                .isEqualTo(org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.SOURCE_COMMITTED);
        assertThat(progress.retired()).contains(true);
        var head = processes.originalLanceHead(catalog, schema, table);
        assertThat(head.version()).isPositive();
    }

    static void requireNoUnacceptedBlobStage(IndependentLocalProcesses processes, String catalog, long last)
            throws Exception {
        var head = processes.originalLanceHead(catalog, "default", "records");
        assertThat(head.version()).isEqualTo(last);
        var deployment = processes.sourceDeclaration(catalog).deployment();
        var coverage = processes.stageAuthority().meta().blobCustodyCounts(processes.stageAuthority().coordinator(),
                deployment, "default", "records", head.table(), head.physical(), head.uri());
        assertThat(coverage.accepted()).isEqualTo(last);
    }

    private static List<Integer> read(IndependentLocalProcesses processes, String catalog, long version, S3Client s3,
            Path parent, List<String> names) throws Exception {
        return read(processes, catalog, version, s3, parent, names, false);
    }

    private static List<Integer> read(IndependentLocalProcesses processes, String catalog, long version, S3Client s3,
            Path parent, List<String> names, boolean appended) throws Exception {
        var root = Files.createDirectory(parent.resolve(Long.toString(version)));
        copySnapshot(processes, catalog, "records", version, s3, root);
        try (var allocator = new RootAllocator(32L << 20);
                var dataset = Dataset.open(allocator, root.toString(),
                        new ReadOptions.Builder().setVersion(Math.toIntExact(version)).build());
                var scan = dataset.newScan(new ScanOptions.Builder().columns(names).batchSize(2).build());
                var batches = scan.scanBatches()) {
            assertThat(dataset.version()).isEqualTo(version);
            var fields = dataset.getLanceSchema().fields();
            assertThat(fields).extracting(LanceField::getName).containsExactlyElementsOf(names);
            var seen = new java.util.HashSet<Long>();
            while (batches.loadNextBatch()) {
                var batch = batches.getVectorSchemaRoot();
                for (int row = 0; row < batch.getRowCount(); row++) {
                    var id = (Long) batch.getVector(0).getObject(row);
                    assertThat(seen.add(id)).isTrue();
                    assertThat(batch.getVector(1).getObject(row)).isEqualTo(id == 1L ? 10L : 22L);
                    if (names.contains("payload")) {
                        assertThat(batch.getVector("payload").getObject(row)).isEqualTo(4_294_967_297L);
                    }
                    if (names.contains("quality")) {
                        assertThat(batch.getVector("quality").getObject(row)).isEqualTo(id == 1L ? null : 202L);
                    }
                }
            }
            assertThat(seen).containsExactlyInAnyOrderElementsOf(appended ? List.of(1L, 2L) : List.of(1L));
            return fields.stream().map(LanceField::getId).toList();
        }
    }

    static Map<Long, Long> mergeRows(IndependentLocalProcesses processes, String catalog, long version, S3Client s3,
            Path parent) throws Exception {
        var root = Files.createDirectory(parent.resolve(Long.toString(version)));
        copySnapshot(processes, catalog, "records", version, s3, root);
        var identities = new java.util.HashMap<Long, Long>();
        try (var allocator = new RootAllocator(32L << 20);
                var dataset = Dataset.open(allocator, root.toString(),
                        new ReadOptions.Builder().setVersion(Math.toIntExact(version)).build());
                var scan = dataset.newScan(new ScanOptions.Builder().columns(List.of("id", "score", "payload"))
                        .withRowId(true).batchSize(2).build());
                var batches = scan.scanBatches()) {
            assertThat(dataset.version()).isEqualTo(version);
            while (batches.loadNextBatch()) {
                var batch = batches.getVectorSchemaRoot();
                var ids = (org.apache.arrow.vector.UInt8Vector) batch.getVector("_rowid");
                for (int row = 0; row < batch.getRowCount(); row++) {
                    long key = (long) batch.getVector("id").getObject(row);
                    assertThat(batch.getVector("score").getObject(row)).isEqualTo(key * 10);
                    assertThat(batch.getVector("payload").getObject(row)).isEqualTo(key * 100);
                    assertThat(ids.isNull(row)).isFalse();
                    assertThat(identities.put(key, ids.get(row))).isNull();
                }
            }
        }
        assertThat(identities.values()).doesNotHaveDuplicates();
        return Map.copyOf(identities);
    }

    static void verifyReplacements(IndependentLocalProcesses processes, String catalog, long before, S3Client s3,
            Path parent) throws Exception {
        for (long version = before; version <= before + 7; version++) {
            var root = Files.createDirectory(parent.resolve(Long.toString(version)));
            copySnapshot(processes, catalog, "records", version, s3, root);
        }
        var report = parent.resolve("replacements.log");
        var python = System.getProperty("pangrova.e2e.lance.python", "python3");
        var process = new ProcessBuilder(python, "-I", "-c", """
                import lance, sys
                from pathlib import Path
                assert lance.__version__ == "15.0.0"
                lineage, previous, expected = {}, {}, {}
                changes = [
                    {10: (1, 100), 20: (2, 200), 30: (3, 300)},
                    {20: (12, 200)},
                    {20: (22, 222), 40: (44, 444)},
                    {20: (44, 222), 40: (88, 444)},
                    {10: None},
                    {30: (9, 300)},
                    {50: (5, 500)},
                    {120: (22, 222), 140: (44, 444)},
                ]
                for i, delta in enumerate(changes):
                    version = int(sys.argv[2]) + i
                    ds = lance.dataset(str(Path(sys.argv[1]) / str(version)))
                    assert ds.version == version
                    rows = ds.scanner(columns=["id", "score", "payload"], with_row_id=True,
                                      with_row_address=True).to_table().to_pylist()
                    for key, value in delta.items():
                        if value is None:
                            del expected[key]
                        else:
                            expected[key] = value
                    assert len(rows) == ds.count_rows() == len(expected), rows
                    assert {r["id"]: (r["score"], r["payload"]) for r in rows} == expected, rows
                    addresses = {r["id"]: r["_rowaddr"] for r in rows}
                    assert len(set(addresses.values())) == len(expected) and None not in addresses.values(), rows
                    for row in rows:
                        key, identity = row["id"], row["_rowid"]
                        assert identity is not None and lineage.setdefault(key, identity) == identity, rows
                        if key in previous:
                            assert (previous[key] != addresses[key]) == (key in delta), (previous, addresses)
                    assert len(set(lineage.values())) == len(lineage), lineage
                    previous = addresses
                    print("Lance SDK", lance.__version__, "version", version, "identities", lineage, addresses)
                """, parent.toString(), Long.toString(before))
                .redirectErrorStream(true).redirectOutput(report.toFile()).start();
        checkedManifest(parent.resolve(Long.toString(before + 7)), report, process, false);
    }

    static void verifyDeletion(IndependentLocalProcesses processes, String catalog, long before, S3Client s3,
            Path parent) throws Exception {
        assertThat(before).isOne();
        // Java SDK 0.39 cannot decode Lance 15's inline deletion flag (524288).
        // Export unchanged SDK inputs for the independent Rust SDK consumer.
        String destination = System.getenv("PANGROVA_LANCE_DELETE_ORACLE_ROOT");
        var output = destination == null ? parent : Files.createDirectory(Path.of(destination));
        for (long version = before; version <= before + 9; version++) {
            var root = Files.createDirectory(output.resolve(Long.toString(version)));
            copySnapshot(processes, catalog, "records", version, s3, root);
        }
        // Independently check the original stable identities through the Java SDK as well.
        try (var allocator = new RootAllocator(32L << 20);
                var dataset = Dataset.open(allocator, output.resolve("1").toString(),
                        new ReadOptions.Builder().setVersion(1).build());
                var scan = dataset.newScan(new ScanOptions.Builder().columns(List.of("id"))
                        .withRowId(true).batchSize(2).build());
                var batches = scan.scanBatches()) {
            var keys = new java.util.HashMap<Long, Long>();
            while (batches.loadNextBatch()) {
                var batch = batches.getVectorSchemaRoot();
                var ids = (org.apache.arrow.vector.UInt8Vector) batch.getVector("_rowid");
                for (int row = 0; row < batch.getRowCount(); row++) {
                    long key = (long) batch.getVector("id").getObject(row);
                    assertThat(ids.isNull(row)).isFalse();
                    assertThat(keys.put(key, ids.get(row))).isNull();
                }
            }
            assertThat(keys.keySet()).containsExactlyInAnyOrder(101L, 205L, 303L, 409L);
            assertThat(keys.values()).doesNotHaveDuplicates();
        }
    }

    static String sdkManifestPath(long version) {
        var reverse = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE).subtract(BigInteger.valueOf(version));
        return String.format(Locale.ROOT, "_versions/%020d.manifest", reverse);
    }

    /** Copies only the exact immutable manifest and DATA members recorded by Meta for the selected version. */
    private static void copySnapshot(IndependentLocalProcesses processes, String catalog, String table, long version,
            S3Client s3, Path root) throws Exception {
        var original = processes.publishedLance(catalog, "default", table, version);
        var accepted = original.reference();
        var manifest = original.manifest();
        assertThat(accepted.version()).isEqualTo(version);
        assertThat(manifest.uri()).isEqualTo(accepted.datasetUri() + "/" + accepted.manifestRelativePath());
        assertThat(manifest.sha256()).isEqualTo(HexFormat.of().formatHex(accepted.manifestSha256()));
        assertThat(manifest.revision().scopeSha256()).isEqualTo(accepted.exactRevisionScopeSha256());
        assertThat(manifest.revision().sizeBytes()).isEqualTo(accepted.manifestSize());
        copyExact(s3, manifest, root.resolve(sdkManifestPath(version)));
        var paths = new java.util.HashSet<String>();
        for (var member : original.members()) {
            assertThat(member.uri()).startsWith(accepted.datasetUri() + "/data/");
            assertThat(member.revision().scopeSha256()).isEqualTo(accepted.exactRevisionScopeSha256());
            String relative = member.uri().substring(accepted.datasetUri().length() + 1);
            AcceptedSourceSnapshot.requireRelativePath(relative);
            assertThat(paths.add(relative)).isTrue();
            copyExact(s3, member, root.resolve(relative));
        }
    }

    private static void copyExact(S3Client s3, ExactReceipt receipt, Path destination) throws Exception {
        var revision = receipt.revision();
        assertThat(revision.sizeBytes()).isPositive().isLessThanOrEqualTo(64L * 1024 * 1024);
        var uri = java.net.URI.create(receipt.uri());
        String bucket = uri.getHost();
        String key = uri.getPath().substring(1);
        assertThat(revision.objectKey()).isEqualTo(key);
        try (var object = s3.getObject(r -> r.bucket(bucket).key(key).versionId(revision.versionId()))) {
            assertThat(object.response().versionId()).isEqualTo(revision.versionId());
            byte[] bytes = object.readNBytes(Math.toIntExact(revision.sizeBytes()) + 1);
            assertThat(bytes).hasSize(Math.toIntExact(revision.sizeBytes()));
            assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(receipt.sha256());
            Files.createDirectories(destination.getParent());
            Files.write(destination, bytes, java.nio.file.StandardOpenOption.CREATE_NEW);
        }
    }
}
