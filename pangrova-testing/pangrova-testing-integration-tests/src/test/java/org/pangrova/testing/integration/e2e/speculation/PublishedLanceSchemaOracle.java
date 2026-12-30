package org.pangrova.testing.integration.e2e.speculation;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.ipc.ScanOptions;
import com.lancedb.lance.schema.LanceField;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.StructVector;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.testing.integration.control.file.FrozenStagePublicationAssertions;
import software.amazon.awssdk.services.s3.S3Client;

import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Reopens the CLI's original S3 revisions in an independent Java SDK without running the product reader. */
final class PublishedLanceSchemaOracle {
    private static final long LIMIT = 8L << 20;

    private PublishedLanceSchemaOracle() {}

    static void verify(DataSource database, String catalog, long before, S3Client s3, Path root) throws Exception {
        var original = read(database, catalog, before, s3, root, List.of("id", "score", "payload"));
        var renamed = read(database, catalog, before + 1, s3, root, List.of("id", "points", "payload"));
        var dropped = read(database, catalog, before + 2, s3, root, List.of("id", "points"));
        var added = read(database, catalog, before + 3, s3, root, List.of("id", "points", "quality"));
        var names = List.of("id", "points", "quality");
        var appended = read(database, catalog, before + 4, s3, root, names, true);
        assertThat(appended).isEqualTo(added);
        verifyTransactions(database, catalog, before, before + 4, s3);
        assertThat(renamed).isEqualTo(original);
        assertThat(dropped).isEqualTo(original.subList(0, 2));
        assertThat(added.subList(0, 2)).isEqualTo(dropped);
        assertThat(added.get(2)).isGreaterThan(java.util.Collections.max(original));
    }

    private record Identity(long stable, long address) {}

    static void verifyWidening(DataSource db, String catalog, long original, S3Client s3, Path parent)
            throws Exception {
        var identities = new java.util.HashMap<Long, Identity>();
        List<Integer> oldIds = List.of();
        List<Integer> newIds = List.of();
        for (int offset = 0; offset <= 2; offset++) {
            long version = original + offset;
            var root = Files.createDirectory(parent.resolve(Long.toString(version)));
            copySnapshot(db, catalog, version, s3, root);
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
        verifyTransactions(db, catalog, original, original + 2, s3);
    }

    record BtreeSnapshot(Path manifest, LanceBtreeRowsOracle.Snapshot contents) {
        Map<Long, LanceBtreeRowsOracle.Row> rows() { return contents.rows(); }

        long address(long key) {
            var address = contents.addresses().get(key);
            if (address == null) throw new IllegalArgumentException("Missing physical BTree probe key: " + key);
            return address;
        }
    }

    static BtreeSnapshot observeBtree(DataSource database, String catalog, long version, S3Client s3,
            Path parent, boolean indexed, Map<Long, Long> expectedScores, long probeId) throws Exception {
        return observeBtree(database, catalog, version, s3, parent, indexed ? 1 : 0, expectedScores, probeId);
    }

    static BtreeSnapshot observeBtree(DataSource database, String catalog, long version, S3Client s3,
            Path parent, int segments, Map<Long, Long> expectedScores, long probeId) throws Exception {
        long probeScore = Objects.requireNonNull(expectedScores.get(probeId), "BTree probe must select a known row");
        var root = Files.createDirectory(parent.resolve(Long.toString(version)));
        copySnapshot(database, catalog, version, s3, root);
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
    static void verifyBtreeRetirement(DataSource db, String catalog, long indexed, S3Client s3, Path parent,
            String remapped) throws Exception {
        verifyTransactions(db, catalog, indexed, indexed + 1, s3);
        var python = System.getProperty("pangrova.e2e.lance.python", "python3");
        var report = parent.resolve("retired-" + indexed + ".log");
        var successor = parent.resolve(Long.toString(indexed + 1));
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
                """, parent.resolve(Long.toString(indexed)).toString(), successor.toString(), remapped)
                .redirectErrorStream(true).redirectOutput(report.toFile()).start();
        checkedManifest(successor, report, process, false);
    }

    static Path verifySearch(DataSource database, String catalog, long version, S3Client s3,
            Path parent, int dimensions, boolean indexed) throws Exception {
        var root = Files.createDirectory(parent.resolve(Long.toString(version)));
        copySnapshot(database, catalog, version, s3, root);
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

    static void verifyOriginalMediaHold(IndependentLocalProcesses processes, DataSource db, String parent, String execution) throws Exception {
        var owner = org.pangrova.connector.api.index.SnapshotPinOwner.forOriginalRetainedMedia(execution);
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT released_at FROM managed_source_retained_snapshot_pins
                WHERE fingerprint=? AND owner_namespace=? AND owner_generation=? AND owner_attempt=?
                """)) {
            query.setString(1, parent);
            query.setString(2, owner.indexId());
            query.setInt(3, owner.generation());
            query.setString(4, owner.attemptId());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getTimestamp(1)).isNotNull();
                assertThat(row.next()).isFalse();
            }
        }
        var entry = OriginalBlobAdmissionEvidence.read(processes, execution);
        var write = org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(entry.writeOutputBinding()).getLance();
        var media = write.getOriginalInputAllocation().getRetainedMedia();
        if (media.getSelection().getClosureProfileValue() == 2) {
            assertThat(media.getSelection().getMemberProofsList()).allMatch(proof -> proof.getRole() == 3);
            var descriptor = media.getOriginalPlan().getBlobDescriptor();
            if (descriptor.getPlacement() == org.pangrova.protocol.v2.LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE) {
                assertThat(media.hasPayloadMemberProof()).isFalse();
                assertThat(media.getSelection().getDescriptorObjectsList()).contains(media.getPayload());
            } else {
                assertThat(media.hasPayloadMemberProof()).isTrue();
                assertThat(media.getPayloadMemberProof().getRole()).isEqualTo(4);
                assertThat(media.getPayloadMemberProof().getRelativePath()).isEqualTo(media.getPayload().getRelativePath());
            }
        }
        var scope = org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec
                .decode(entry.authorizationScope());
        assertThat(scope.permissions()).anyMatch(permission ->
                permission.privilege() == org.pangrova.security.api.enums.Privilege.INSERT);
        assertThat(scope.permissions()).anyMatch(permission ->
                permission.readMode() == org.pangrova.security.api.enums.AuthorizedReadMode.RAW_READ
                && permission.privilege() == org.pangrova.security.api.enums.Privilege.SELECT
                && permission.columns().equals(java.util.Set.of("payload")));
    }

    static void shadowOriginalBlob(DataSource db, String catalog, S3Client s3) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT m.object_key,m.version_id,m.bytes FROM managed_source_publications p
                JOIN managed_lance_blob_stage_members m USING(fingerprint)
                WHERE p.catalog_name=? AND p.schema_name='default' AND p.table_name='records'
                    AND p.published_version=4 AND p.state='ACCEPTED' AND m.state='VERIFIED' AND m.role='MEDIA'
                """)) {
            query.setString(1, catalog);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                String key = row.getString(1);
                String version = row.getString(2);
                long bytes = row.getLong(3);
                assertThat(bytes).isBetween(1L, LIMIT);
                assertThat(row.next()).isFalse();
                var replacement = s3.putObject(request -> request.bucket("fixture-bucket").key(key),
                        software.amazon.awssdk.core.sync.RequestBody.fromBytes(new byte[Math.toIntExact(bytes)]));
                assertThat(replacement.versionId()).isNotBlank().isNotEqualTo(version);
            }
        }
    }

    static void verifyBlob(IndependentLocalProcesses processes, DataSource database, String catalog, S3Client s3, Path parent) throws Exception {
        String destination = System.getenv("PANGROVA_LANCE_BLOB_ORACLE_ROOT");
        var output = destination == null ? parent : Files.createDirectory(Path.of(destination));
        for (long version = 1; version <= 10; version++) {
            copySnapshot(database, catalog, version, s3, Files.createDirectory(output.resolve(Long.toString(version))));
        }
        verifyTransactions(database, catalog, 1, 10, s3);
        try (var connection = database.getConnection(); var query = connection.prepareStatement("""
                SELECT parent.fingerprint,child.execution_id FROM managed_source_publications parent
                JOIN managed_source_publications child USING(catalog_name,schema_name,table_name)
                WHERE parent.catalog_name=? AND parent.schema_name='default' AND parent.table_name='records'
                    AND parent.published_version IN (4,5,6,7,8,9) AND child.published_version=parent.published_version+1
                    AND parent.state='ACCEPTED' AND child.state='ACCEPTED'
                ORDER BY parent.published_version
                """)) {
            query.setString(1, catalog);
            try (var rows = query.executeQuery()) {
                for (int copy = 0; copy < 6; copy++) {
                    assertThat(rows.next()).isTrue();
                    verifyOriginalMediaHold(processes, database, rows.getString(1), rows.getString(2));
                    if (copy == 4) {
                        verifyExternalReceipt(processes, database, catalog, rows.getString(2), output);
                    } else if (copy >= 2) {
                        verifyInlineCopy(processes, database, rows.getString(1), rows.getString(2), copy == 2);
                    }
                }
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static void verifyExternalReceipt(IndependentLocalProcesses processes, DataSource db, String catalog, String execution, Path output)
            throws Exception {
        var entry = OriginalBlobAdmissionEvidence.read(processes, execution);
        var write = org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(entry.writeOutputBinding()).getLance();
        var media = write.getOriginalInputAllocation().getRetainedMedia();
        assertThat(media.getExternalReference()).isTrue();
        assertThat(media.getSelection().getAcceptedSnapshot()).isEqualTo(write.getBaseSnapshot());
        assertThat(media.getSelection().getStableRowId()).isEqualTo(3);
        assertThat(media.getRangeOffset()).isEqualTo(23);
        assertThat(media.getRangeLength()).isEqualTo(70001);
        var payload = media.getPayload();
        var revision = payload.getRevision();
        if (media.getSelection().getClosureProfileValue() == 2) {
            requireTypedExternalOwner(db, catalog, media);
        } else {
            // Both descendants retain the original physical owner after the write pin drains.
            try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                    SELECT p.published_version,r.object_key,r.version_id,r.size_bytes,r.content_sha256
                    FROM managed_source_publications p JOIN managed_source_exact_closure_members m USING(fingerprint)
                    JOIN managed_source_publications owner ON owner.fingerprint=m.receipt_fingerprint
                    JOIN managed_source_exact_closure_receipts r ON r.fingerprint=owner.fingerprint
                        AND r.relative_path=m.relative_path AND r.provider='S3'
                    JOIN managed_source_objects physical ON physical.fingerprint=r.fingerprint
                        AND physical.relative_path=m.relative_path AND physical.purpose='SOURCE'
                        AND physical.cleanup_id IS NULL AND physical.deleted_at IS NULL
                    JOIN managed_lance_blob_stages stage ON stage.fingerprint=p.fingerprint
                    JOIN managed_source_prepare_invocations producer ON producer.invocation_id=stage.invocation_id
                    JOIN managed_source_prepare_invocations observer
                        ON observer.invocation_id=stage.candidate_observer_invocation_id
                        AND observer.worker_endpoint<>producer.worker_endpoint AND observer.state='DRAINED'
                        AND observer.response_sha256=sha256(stage.candidate_observation_bytes)
                    WHERE p.catalog_name=? AND p.schema_name='default' AND p.table_name='records'
                        AND p.published_version IN (8,9,10) AND p.state='ACCEPTED'
                        AND owner.published_version=4 AND owner.state='ACCEPTED' AND p.table_id=owner.table_id
                        AND p.tenant_id=owner.tenant_id AND owner.dataset_uri=p.dataset_uri AND m.relative_path=?
                    ORDER BY p.published_version
                    """)) {
                query.setString(1, catalog);
                query.setString(2, payload.getRelativePath());
                try (var rows = query.executeQuery()) {
                    for (int version = 8; version <= 10; version++) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getLong(1)).isEqualTo(version);
                        assertThat(rows.getString(2)).isEqualTo(revision.getObjectKey());
                        assertThat(rows.getString(3)).isEqualTo(revision.getVersionId());
                        assertThat(rows.getLong(4)).isEqualTo(revision.getSizeBytes());
                        assertThat(rows.getString(5)).isEqualTo(HexFormat.of()
                                .formatHex(payload.getContentSha256().getDigest().toByteArray()));
                    }
                    assertThat(rows.next()).isFalse();
                }
            }
        }
        var digest = HexFormat.of().formatHex(Sha256Digests.sha256().digest(payload.toByteArray()));
        Files.writeString(output.resolve("external-locator"),
                "pangrova-retained://v1/" + digest + "/" + payload.getRelativePath());
    }

    private static void requireTypedExternalOwner(DataSource db, String catalog,
            org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput media) throws Exception {
        var payload = media.getPayload();
        var revision = payload.getRevision();
        assertThat(media.hasPayloadMemberProof()).isTrue();
        var proof = media.getPayloadMemberProof();
        assertThat(proof.getRole()).isEqualTo(4);
        assertThat(proof.getRelativePath()).isEqualTo(payload.getRelativePath());
        assertThat(proof.getCreatedVersion()).isEqualTo(4);
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT p.fingerprint,m.object_key,m.version_id,m.bytes,m.sha256
                FROM managed_source_publications p JOIN managed_lance_blob_stage_members m USING(fingerprint)
                JOIN managed_source_objects physical USING(fingerprint,relative_path)
                WHERE p.catalog_name=? AND p.schema_name='default' AND p.table_name='records'
                    AND p.published_version=4 AND p.state='ACCEPTED' AND p.exact_receipt_protocol=3
                    AND m.relative_path=? AND m.role='MEDIA' AND m.state='VERIFIED'
                    AND m.provider='S3' AND m.scope_sha256=p.exact_revision_scope_sha256
                    AND physical.purpose='SOURCE' AND physical.cleanup_id IS NULL AND physical.deleted_at IS NULL
                """)) {
            q.setString(1, catalog);
            q.setString(2, payload.getRelativePath());
            try (var row = q.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(HexFormat.of().formatHex(proof.getCreatedIntentSha256().toByteArray()))
                        .isEqualTo(row.getString(1));
                assertThat(row.getString(2)).isEqualTo(revision.getObjectKey());
                assertThat(row.getString(3)).isEqualTo(revision.getVersionId());
                assertThat(row.getLong(4)).isEqualTo(revision.getSizeBytes());
                assertThat(row.getString(5)).isEqualTo(HexFormat.of()
                        .formatHex(payload.getContentSha256().getDigest().toByteArray()));
                assertThat(row.next()).isFalse();
            }
        }
        // Current v8/v9/v10 each has a real independent observer; its exact accepted
        // parent pack links prove the inherited owner was not recreated as new media.
        for (int version = 8; version <= 10; version++) {
            var current = IndependentLancePartitionDatasetE2ETest.extentFixtureSnapshot(db, catalog, version);
            var prior = IndependentLancePartitionDatasetE2ETest.extentFixtureSnapshot(db, catalog, version - 1);
            IndependentLancePartitionDatasetE2ETest.requireExtentIndependentObservation(db, current.membershipId());
            assertThat(IndependentLancePartitionDatasetE2ETest.extentFixtureRoot(db, current.membershipId())
                    .getParentPackSha256()).isEqualTo(IndependentLancePartitionDatasetE2ETest
                            .extentFixtureRoot(db, prior.membershipId()).getPackSha256());
        }
    }

    private static void verifyInlineCopy(IndependentLocalProcesses processes, DataSource db, String parent, String execution, boolean range)
            throws Exception {
        var entry = OriginalBlobAdmissionEvidence.read(processes, execution);
        var write = org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(entry.writeOutputBinding()).getLance();
        var media = write.getOriginalInputAllocation().getRetainedMedia();
        assertThat(media.getExternalReference()).isFalse();
        assertThat(media.getExecutionId()).isEqualTo(execution);
        assertThat(media.getSelection().getAcceptedSnapshot()).isEqualTo(write.getBaseSnapshot());
        assertThat(write.getBaseSnapshot().getMembershipId()).isEqualTo(parent);
        assertThat(media.getSelection().getStableRowId()).isZero();
        assertThat(media.getOriginalPlan().getBlobDescriptor().getPlacement())
                .isEqualTo(org.pangrova.protocol.v2.LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE);
        assertThat(media.getPayload().getRelativePath()).startsWith("data/");
        assertThat(media.getSelection().getDescriptorObjectsList()).contains(media.getPayload());
        assertThat(media.getRangeOffset()).isEqualTo(range ? 1 : 0);
        byte[] expected = HexFormat.of().parseHex(range ? "ff00" : "41ff00");
        assertThat(media.getRangeLength()).isEqualTo(expected.length);
        assertThat(media.getRangeSha256().getDigest().toByteArray()).isEqualTo(Sha256Digests.sha256().digest(expected));
    }

    static void requireNoUnacceptedBlobStage(DataSource database, String catalog, int last) throws Exception {
        try (var connection = database.getConnection(); var query = connection.prepareStatement("""
                SELECT p.state,p.published_version,p.row_count,
                    (SELECT count(*) FROM managed_lance_blob_stage_members m
                       WHERE m.fingerprint=p.fingerprint AND m.role='MEDIA' AND m.state='VERIFIED') AS media
                FROM managed_source_publications p
                WHERE p.catalog_name=? AND p.schema_name='default' AND p.table_name='records'
                ORDER BY p.published_version
                """)) {
            query.setString(1, catalog);
            try (var rows = query.executeQuery()) {
                for (long version = 1; version <= last; version++) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString("state")).isEqualTo("ACCEPTED");
                    assertThat(rows.getLong("published_version")).isEqualTo(version);
                    assertThat(rows.getLong("row_count")).isEqualTo(version);
                    if (version >= 4 && version != 9) assertThat(rows.getLong("media")).isPositive();
                    else assertThat(rows.getLong("media")).isZero();
                }
                assertThat(rows.next()).isFalse();
            }
        }
    }

    static Map<Long, Long> mergeRows(DataSource database, String catalog, long version, S3Client s3, Path parent)
            throws Exception {
        var root = Files.createDirectory(parent.resolve(Long.toString(version)));
        copySnapshot(database, catalog, version, s3, root);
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

    static void verifyReplacements(DataSource database, String catalog, long before, S3Client s3, Path parent)
            throws Exception {
        for (long version = before; version <= before + 7; version++) {
            var root = Files.createDirectory(parent.resolve(Long.toString(version)));
            copySnapshot(database, catalog, version, s3, root);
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

    static void verifyDeletion(DataSource database, String catalog, long before, S3Client s3, Path parent)
            throws Exception {
        assertThat(before).isOne();
        // Java SDK 0.39 cannot decode Lance 15's inline deletion flag (524288).
        // Export unchanged SDK inputs for the independent Rust SDK consumer.
        String destination = System.getenv("PANGROVA_LANCE_DELETE_ORACLE_ROOT");
        var output = destination == null ? parent : Files.createDirectory(Path.of(destination));
        for (long version = before; version <= before + 9; version++) {
            var root = Files.createDirectory(output.resolve(Long.toString(version)));
            copySnapshot(database, catalog, version, s3, root);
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
        verifyTransactions(database, catalog, before, before + 9, s3);
        verifyReplacement(database, catalog, before + 8);
    }

    private static void verifyReplacement(DataSource database, String catalog, long version) throws Exception {
        try (var connection = database.getConnection(); var query = connection.prepareStatement("""
                SELECT p.fingerprint, p.inherited_membership, b.published_version AS read_version,
                    m.receipt_fingerprint, p.row_count, w.write_mode, w.base_snapshot_id
                FROM managed_source_publications p
                JOIN managed_source_exact_closure_intents ci ON ci.fingerprint=p.fingerprint
                JOIN managed_source_publications b ON b.fingerprint=ci.base_membership
                    AND b.table_id=p.table_id AND b.state='ACCEPTED' AND b.dataset_uri=p.dataset_uri
                JOIN managed_source_exact_closure_members m ON m.fingerprint=p.fingerprint
                JOIN write_commit_receipts w ON w.commit_fingerprint=p.fingerprint AND w.query_id=p.execution_id
                WHERE p.catalog_name=? AND p.schema_name='default' AND p.table_name='records'
                    AND p.published_version=? AND p.state='ACCEPTED' AND w.state='COMMITTED'
                """)) {
            query.setString(1, catalog);
            query.setLong(2, version);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString("write_mode")).isEqualTo("OVERWRITE");
                assertThat(rows.getLong("read_version")).isEqualTo(version - 1);
                assertThat(rows.getLong("base_snapshot_id")).isEqualTo(version - 1);
                assertThat(rows.getObject("inherited_membership")).isNull();
                assertThat(rows.getString("receipt_fingerprint")).isEqualTo(rows.getString("fingerprint"));
                assertThat(rows.getLong("row_count")).isOne();
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static void verifyTransactions(DataSource database, String catalog, long before, long last, S3Client s3)
            throws Exception {
        verifyTransactions(database, catalog, before, last, s3, "fixture-bucket");
    }

    private static void verifyTransactions(DataSource database, String catalog, long before, long last, S3Client s3,
            String bucket) throws Exception {
        try (var connection = database.getConnection(); var statement = connection.prepareStatement("""
                WITH published AS (
                    SELECT p.published_version,p.fingerprint,p.execution_id,p.dataset_uri,
                        p.exact_revision_scope_sha256,s.invocation_id,s.response_sha256
                    FROM managed_source_publications p
                    JOIN managed_source_exact_closure_seals s USING(fingerprint)
                    WHERE p.catalog_name=? AND p.schema_name='default' AND p.table_name='records'
                        AND p.published_version BETWEEN ? AND ? AND p.state='ACCEPTED'
                )
                SELECT p.published_version,p.invocation_id,m.transaction_object_key,m.transaction_version_id,
                    m.transaction_size,m.transaction_sha256
                FROM published p JOIN managed_source_mutation_preparations m USING(fingerprint,execution_id,invocation_id)
                WHERE m.transaction_provider='S3' AND m.response_bytes IS NOT NULL
                    AND m.response_sha256=p.response_sha256
                UNION ALL
                SELECT p.published_version,p.invocation_id,t.object_key,t.object_version,t.bytes,encode(t.sha256,'hex')
                FROM published p JOIN write_commit_reserved_objects t USING(fingerprint)
                WHERE t.uri=p.dataset_uri||'/'||ordinary_final_transaction_relative(p.fingerprint)
                    AND t.provider='S3' AND t.storage_scope=p.exact_revision_scope_sha256 AND t.state='VERIFIED'
                UNION ALL
                SELECT p.published_version,p.invocation_id,t.object_key,t.object_version,t.bytes,encode(t.sha256,'hex')
                FROM published p JOIN write_commit_reserved_objects t USING(fingerprint)
                JOIN iceberg_object_owners o ON o.maintenance_publication_fingerprint=p.fingerprint
                WHERE t.uri=p.dataset_uri||'/_transactions/'||(p.published_version-1)::text||'-'||p.execution_id||'.txn'
                    AND t.provider='S3' AND t.storage_scope=p.exact_revision_scope_sha256 AND t.state='VERIFIED'
                UNION ALL
                SELECT p.published_version,p.invocation_id,t.object_key,t.version_id,t.bytes,t.sha256
                FROM published p JOIN managed_lance_blob_stages b USING(fingerprint,invocation_id)
                JOIN managed_lance_blob_stage_members t USING(fingerprint)
                WHERE t.role='TRANSACTION' AND t.provider='S3' AND t.scope_sha256=p.exact_revision_scope_sha256
                    AND t.state='VERIFIED' AND sha256(b.retirement_bytes)=p.response_sha256
                ORDER BY published_version
                """)) {
            statement.setString(1, catalog);
            statement.setLong(2, before);
            statement.setLong(3, last);
            try (var rows = statement.executeQuery()) {
                for (long version = before; version <= last; version++) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong("published_version")).isEqualTo(version);
                    String key = rows.getString("transaction_object_key");
                    String revision = rows.getString("transaction_version_id");
                    long size = rows.getLong("transaction_size");
                    assertThat(size).isBetween(1L, LIMIT);
                    try (var object = s3.getObject(r -> r.bucket(bucket).key(key).versionId(revision))) {
                        assertThat(object.response().versionId()).isEqualTo(revision);
                        var bytes = object.readNBytes(Math.toIntExact(size) + 1);
                        assertThat(bytes).hasSize(Math.toIntExact(size));
                        String digest = Sha256Digests.sha256Hex(bytes);
                        assertThat(digest).isEqualTo(rows.getString("transaction_sha256"));
                        org.slf4j.LoggerFactory.getLogger(PublishedLanceSchemaOracle.class)
                                .info("Lance invocation={} transaction={}", rows.getString("invocation_id"), digest);
                    }
                }
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static List<Integer> read(DataSource database, String catalog, long version, S3Client s3,
            Path parent, List<String> names) throws Exception {
        return read(database, catalog, version, s3, parent, names, false);
    }

    private static List<Integer> read(DataSource database, String catalog, long version, S3Client s3,
            Path parent, List<String> names, boolean appended) throws Exception {
        var root = Files.createDirectory(parent.resolve(Long.toString(version)));
        copySnapshot(database, catalog, version, s3, root);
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

    private record SnapshotTarget(String catalog, String table, String bucket, String fingerprint) {}

    static ExactManagedFileReference verifyStageFile(DataSource database, String catalog, String table,
            String column,
            IndependentStageStorage storage, Path root, FrozenStagePublicationAssertions.Published publication)
            throws Exception {
        var target = new SnapshotTarget(catalog, table, storage.managedBucket(), publication.fingerprint());
        long version = publication.version();
        copySnapshot(database, target, version, storage.objects(), Files.createDirectory(root));
        assertThat(publication.sources()).hasSize(1);
        var source = publication.sources().get(0);
        try (var allocator = new RootAllocator(32L << 20);
                var dataset = Dataset.open(allocator, root.toString(),
                        new ReadOptions.Builder().setVersion(Math.toIntExact(version)).build());
                var scan = dataset.newScan(new ScanOptions.Builder().columns(List.of(column)).batchSize(1).build());
                var batches = scan.scanBatches()) {
            assertThat(dataset.version()).isEqualTo(version);
            int rows = 0;
            ExactManagedFileReference selected = null;
            while (batches.loadNextBatch()) {
                var batch = batches.getVectorSchemaRoot();
                if (batch.getRowCount() == 0) continue;
                assertThat(batch.getRowCount()).isEqualTo(1);
                assertThat(++rows).as("one FILE row in the accepted snapshot").isEqualTo(1);
                var file = (StructVector) batch.getVector(column);
                assertThat(file.isNull(0)).isFalse();
                var reference = ExactManagedFileReference.parse(
                        file.getChild("uri", VarCharVector.class).getObject(0).toString(),
                        file.getChild("mime_type", VarCharVector.class).getObject(0).toString(),
                        file.getChild("size", BigIntVector.class).get(0),
                        file.getChild("checksum", VarCharVector.class).getObject(0).toString());
                assertThat(Sha256Digests.sha256Hex(reference.uri()))
                        .as("published FILE locator matches its original frozen binding")
                        .isEqualTo(source.locatorSha256());
                assertThat(reference.mimeType()).isEqualTo("application/octet-stream");
                assertThat(reference.object().size()).isEqualTo(source.bytes());
                assertThat(reference.object().checksum()).isEqualTo(source.contentSha256());
                selected = reference;
            }
            assertThat(rows).isEqualTo(1);
            return Objects.requireNonNull(selected);
        }
    }

    static boolean retainedFileCommitted(DataSource db, String execution, String source) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT r.state, pin.released_at
                FROM write_commit_receipts r
                LEFT JOIN managed_source_retained_snapshot_pins pin
                    ON pin.owner_namespace='stage-file-read:' || r.query_id
                    AND pin.owner_generation=0 AND pin.owner_attempt=? AND pin.fingerprint=?
                WHERE r.query_id=?
                """)) {
            query.setString(1, source);
            query.setString(2, source);
            query.setString(3, execution);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return false;
                // Submission precedes member verification. A PENDING journal row still
                // owns the original pin and must not tear down the independent observer.
                String state = rows.getString(1);
                boolean released = rows.getTimestamp(2) != null;
                assertThat(rows.next()).isFalse();
                if ("PENDING".equals(state)) return false;
                assertThat(state).isEqualTo("COMMITTED");
                return released;
            }
        }
    }

    static org.pangrova.protocol.v2.LanceWriteBinding requireOriginalHeldFileCopy(IndependentLocalProcesses processes, DataSource db,
            FrozenStagePublicationAssertions.Published source, String execution, byte[] expected) throws Exception {
        var entry = OriginalBlobAdmissionEvidence.read(processes, execution);
        var write = org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(entry.writeOutputBinding()).getLance();
        var allocation = write.getOriginalInputAllocation();
        assertThat(allocation.hasRetainedFile()).isTrue();
        assertThat(allocation.hasRetainedMedia()).isFalse();
        var wire = allocation.getRetainedFile();
        var held = org.pangrova.protocol.catalog.OriginalRetainedFile.require(wire,
                execution, ProcessSecurityAuthority.TENANT);
        var member = source.sources().get(0);
        assertThat(held.holdId()).isEqualTo("stage-file-read:" + execution);
        assertThat(held.snapshot().membershipId()).isEqualTo(source.fingerprint());
        assertThat(held.snapshot().version()).isEqualTo(source.version());
        assertThat(held.snapshot().membershipId()).isNotEqualTo(write.getBaseSnapshot().getMembershipId());
        assertThat(held.column()).isEqualTo("attachment");
        assertThat(held.destination()).isEqualTo("payload");
        assertThat(held.locatorSha256()).isEqualTo(member.locatorSha256());
        assertThat(wire.getRevision().getObjectKey()).isEqualTo(member.key());
        assertThat(wire.getRevision().getVersionId()).isEqualTo(member.version());
        assertThat(wire.getRevision().getSizeBytes()).isEqualTo(expected.length);
        assertThat(held.contentSha256()).isEqualTo(Sha256Digests.sha256Hex(expected));
        var scope = org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec
                .decode(entry.authorizationScope());
        assertThat(scope.permissions()).anyMatch(permission ->
                permission.privilege() == org.pangrova.security.api.enums.Privilege.INSERT);
        assertThat(scope.permissions()).anyMatch(permission ->
                permission.privilege() == org.pangrova.security.api.enums.Privilege.SELECT
                && permission.readMode() == org.pangrova.security.api.enums.AuthorizedReadMode.RAW_READ
                && permission.columns().equals(java.util.Set.of("attachment")));

        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT count(*),bool_or(fingerprint=?),bool_or(fingerprint=?),
                    bool_and(drained_at IS NOT NULL AND execution_drained_at IS NOT NULL)
                FROM managed_source_task_read_roots WHERE execution_id=? GROUP BY issuance_event_id
                """)) {
            query.setString(1, source.fingerprint());
            query.setString(2, write.getBaseSnapshot().getMembershipId());
            query.setString(3, execution);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(2);
                assertThat(rows.getBoolean(2)).isTrue();
                assertThat(rows.getBoolean(3)).isTrue();
                assertThat(rows.getBoolean(4)).isTrue();
                assertThat(rows.next()).isFalse();
            }
        }
        return write;
    }

    static void verifyFileCopy(IndependentLocalProcesses processes, DataSource db, String catalog, IndependentStageStorage storage, Path root,
            FrozenStagePublicationAssertions.Published source, String execution, byte[] expected, int published)
            throws Exception {
        var write = requireOriginalHeldFileCopy(processes, db, source, execution, expected);
        var journal = new org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal(db);
        var child = journal.getReceipt(execution).orElseThrow();
        assertThat(child.publication().publishedVersion()).isEqualTo(published);
        assertThat(write.getBaseSnapshot().getVersion()).isEqualTo(published - 1);
        verifyTransactions(db, catalog, 1, published, storage.objects(), storage.managedBucket());
        Files.createDirectory(root);
        for (int version = published - 1; version <= published; version++) {
            String fingerprint = version < published
                    ? write.getBaseSnapshot().getMembershipId() : child.commitFingerprint();
            var target = new SnapshotTarget(catalog, "records", storage.managedBucket(), fingerprint);
            var directory = Files.createDirectory(root.resolve(Integer.toString(version)));
            copySnapshot(db, target, version, storage.objects(), directory);
            var python = System.getProperty("pangrova.e2e.lance.python", "python3");
            var report = root.resolve("retained-" + version + ".log");
            var process = new ProcessBuilder(python, "-I", "-c", """
                    import hashlib, lance, sys
                    assert lance.__version__ == "15.0.0"
                    ds = lance.dataset(sys.argv[1])
                    version = int(sys.argv[2])
                    assert ds.version == version and ds.count_rows() == version
                    assert ds.to_table(columns=['id'])['id'].to_pylist() == [101, 202, 303][:version]
                    blobs = ds.take_blobs("payload", indices=list(range(version)))
                    assert len(blobs) == version
                    for i, blob in enumerate(blobs):
                        assert blob is not None
                        try:
                            data = blob.read()
                            if i == 0:
                                assert data == bytes([65, 255, 0])
                            else:
                                assert len(data) == int(sys.argv[3])
                                assert hashlib.sha256(data).hexdigest() == sys.argv[4]
                            print("Lance", lance.__version__, "version", version, "row", i,
                                  "bytes", len(data), "sha256", hashlib.sha256(data).hexdigest())
                        finally:
                            blob.close()
                    """, directory.toString(), Integer.toString(version), Integer.toString(expected.length),
                    Sha256Digests.sha256Hex(expected)).redirectErrorStream(true).redirectOutput(report.toFile()).start();
            checkedManifest(directory, report, process, false);
        }
    }

    static String sdkManifestPath(long version) {
        var reverse = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE).subtract(BigInteger.valueOf(version));
        return String.format(Locale.ROOT, "_versions/%020d.manifest", reverse);
    }

    private static void copySnapshot(DataSource database, String catalog, long version,
            S3Client s3, Path root) throws Exception {
        copySnapshot(database, new SnapshotTarget(catalog, "records", "fixture-bucket", null), version, s3, root);
    }

    private static boolean directTypedSnapshot(DataSource db, SnapshotTarget target, long version) throws Exception {
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT exact_receipt_protocol FROM managed_source_publications
                WHERE catalog_name=? AND schema_name='default' AND table_name=?
                    AND published_version=? AND state='ACCEPTED' AND (CAST(? AS text) IS NULL OR fingerprint=?)
                """)) {
            q.setString(1, target.catalog());
            q.setString(2, target.table());
            q.setLong(3, version);
            q.setString(4, target.fingerprint());
            q.setString(5, target.fingerprint());
            try (var row = q.executeQuery()) {
                assertThat(row.next()).isTrue();
                boolean typed = row.getInt(1) == 3;
                assertThat(row.next()).isFalse();
                return typed;
            }
        }
    }

    /** Test-only bounded independent SDK oracle for direct typed append, not an online membership resolver. */
    private static void copyTypedAppendSnapshot(DataSource db, SnapshotTarget target, long version,
            S3Client s3, Path root) throws Exception {
        assertThat(version).isBetween(1L, 64L);
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                WITH RECURSIVE lineage AS (
                    SELECT p.*,s.data_count,s.data_bytes
                    FROM managed_source_publications p JOIN managed_source_exact_closure_seals s USING(fingerprint)
                    WHERE p.catalog_name=? AND p.schema_name='default' AND p.table_name=?
                        AND p.published_version=? AND p.state='ACCEPTED' AND p.exact_receipt_protocol=3
                        AND (CAST(? AS text) IS NULL OR p.fingerprint=?)
                    UNION ALL
                    SELECT p.*,s.data_count,s.data_bytes
                    FROM managed_source_publications p JOIN managed_source_exact_closure_seals s USING(fingerprint)
                    JOIN lineage child ON p.fingerprint=child.inherited_membership
                        AND p.published_version=child.published_version-1
                        AND p.catalog_name=child.catalog_name AND p.catalog_incarnation=child.catalog_incarnation
                        AND p.tenant_id=child.tenant_id AND p.table_id=child.table_id
                        AND p.generation=child.generation AND p.dataset_uri=child.dataset_uri
                        AND p.exact_revision_scope_sha256=child.exact_revision_scope_sha256
                    WHERE p.state='ACCEPTED' AND p.exact_receipt_protocol=3
                ), target AS (
                    SELECT * FROM lineage WHERE published_version=?
                )
                SELECT t.manifest_relative_path,t.manifest_sha256,t.data_count,t.data_bytes,
                    m.relative_path,m.object_key,m.version_id,m.bytes,m.sha256,m.role,
                    (SELECT count(*) FROM lineage) AS lineage_count,
                    (SELECT count(*) FROM lineage WHERE published_version=1 AND base_version=0
                        AND inherited_membership IS NULL) AS genesis_count
                FROM lineage p JOIN managed_lance_blob_stage_members m USING(fingerprint) CROSS JOIN target t
                WHERE m.provider='S3' AND m.scope_sha256=p.exact_revision_scope_sha256 AND m.state='VERIFIED'
                    AND (m.role IN ('DATA','MEDIA') OR (m.role='MANIFEST' AND p.fingerprint=t.fingerprint))
                ORDER BY p.published_version,m.ordinal
                """)) {
            q.setString(1, target.catalog());
            q.setString(2, target.table());
            q.setLong(3, version);
            q.setString(4, target.fingerprint());
            q.setString(5, target.fingerprint());
            q.setLong(6, version);
            long remaining = -1;
            long remainingDataBytes = -1;
            long budget = LIMIT;
            int manifests = 0;
            var paths = new java.util.HashSet<String>();
            try (var rows = q.executeQuery()) {
                while (rows.next()) {
                    assertThat(rows.getLong("lineage_count")).isEqualTo(version);
                    assertThat(rows.getLong("genesis_count")).isOne();
                    if (remaining < 0) {
                        remaining = rows.getLong("data_count") + 1;
                        remainingDataBytes = rows.getLong("data_bytes");
                    }
                    assertThat(remaining--).isPositive();
                    long bytes = rows.getLong("bytes");
                    assertThat(bytes).isBetween(1L, budget);
                    budget -= bytes;
                    String relative = rows.getString("relative_path");
                    AcceptedSourceSnapshot.requireRelativePath(relative);
                    assertThat(paths.add(relative)).isTrue();
                    String key = rows.getString("object_key");
                    String revision = rows.getString("version_id");
                    try (var object = s3.getObject(r -> r.bucket(target.bucket()).key(key).versionId(revision))) {
                        assertThat(object.response().versionId()).isEqualTo(revision);
                        byte[] body = object.readNBytes(Math.toIntExact(bytes) + 1);
                        assertThat(body).hasSize(Math.toIntExact(bytes));
                        byte[] digest = Sha256Digests.sha256().digest(body);
                        assertThat(HexFormat.of().formatHex(digest)).isEqualTo(rows.getString("sha256"));
                        if ("MANIFEST".equals(rows.getString("role"))) {
                            manifests++;
                            assertThat(relative).isEqualTo(rows.getString("manifest_relative_path"));
                            assertThat(digest).containsExactly(rows.getBytes("manifest_sha256"));
                            relative = sdkManifestPath(version);
                        } else {
                            remainingDataBytes -= bytes;
                        }
                        var destination = root.resolve(relative);
                        Files.createDirectories(destination.getParent());
                        Files.write(destination, body, java.nio.file.StandardOpenOption.CREATE_NEW);
                    }
                }
            }
            assertThat(remaining).isZero();
            assertThat(remainingDataBytes).isZero();
            assertThat(manifests).isOne();
        }
    }

    private static void copySnapshot(DataSource database, SnapshotTarget target, long version,
            S3Client s3, Path root) throws Exception {
        if (directTypedSnapshot(database, target, version)) {
            copyTypedAppendSnapshot(database, target, version, s3, root);
            return;
        }
        try (var connection = database.getConnection(); var query = connection.prepareStatement("""
                WITH published AS (
                    SELECT p.fingerprint,p.manifest_relative_path,p.manifest_sha256,p.execution_id,s.data_count
                    FROM managed_source_publications p JOIN managed_source_exact_closure_seals s USING(fingerprint)
                    WHERE p.catalog_name=? AND p.schema_name='default' AND p.table_name=?
                        AND p.published_version=? AND p.state='ACCEPTED' AND p.naming_scheme='V2'
                        AND (CAST(? AS text) IS NULL OR p.fingerprint=?)
                ), members AS (
                    SELECT fingerprint, fingerprint AS receipt_fingerprint, manifest_relative_path AS relative_path
                    FROM published
                    UNION ALL
                    SELECT m.fingerprint,m.receipt_fingerprint,m.relative_path
                    FROM managed_source_exact_closure_members m JOIN published USING(fingerprint)
                )
                SELECT p.*,r.relative_path,r.object_key,r.version_id,r.size_bytes,r.content_sha256
                FROM published p JOIN members m ON p.fingerprint=m.fingerprint
                JOIN managed_source_exact_closure_receipts r ON r.fingerprint=m.receipt_fingerprint
                    AND r.relative_path=m.relative_path AND r.provider='S3'
                """)) {
            query.setString(1, target.catalog());
            query.setString(2, target.table());
            query.setLong(3, version);
            query.setString(4, target.fingerprint());
            query.setString(5, target.fingerprint());
            int remaining = -1;
            long budget = LIMIT;
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    int count = rows.getInt("data_count");
                    if (remaining == -1) remaining = count + 1;
                    assertThat(remaining).isPositive();
                    remaining--;
                    long size = rows.getLong("size_bytes");
                    assertThat(size).isBetween(1L, budget);
                    budget -= size;
                    String key = rows.getString("object_key");
                    String revision = rows.getString("version_id");
                    String relative = rows.getString("relative_path");
                    AcceptedSourceSnapshot.requireRelativePath(relative);
                    try (var object = s3.getObject(r -> r.bucket(target.bucket()).key(key).versionId(revision))) {
                        assertThat(object.response().versionId()).isEqualTo(revision);
                        var bytes = object.readNBytes(Math.toIntExact(size) + 1);
                        assertThat(bytes).hasSize(Math.toIntExact(size));
                        var digest = Sha256Digests.sha256().digest(bytes);
                        assertThat(HexFormat.of().formatHex(digest)).isEqualTo(rows.getString("content_sha256"));
                        if (relative.equals(rows.getString("manifest_relative_path"))) {
                            assertThat(digest).containsExactly(rows.getBytes("manifest_sha256"));
                            // Only the independent SDK's local lookup name changes. The manifest bytes stay intact.
                            relative = sdkManifestPath(version);
                            org.slf4j.LoggerFactory.getLogger(PublishedLanceSchemaOracle.class)
                                    .info("Lance version={} execution={} membership={} manifest={}", version,
                                            rows.getString("execution_id"), rows.getString("fingerprint"),
                                            rows.getString("content_sha256"));
                        }
                        var destination = root.resolve(relative);
                        Files.createDirectories(destination.getParent());
                        Files.write(destination, bytes, java.nio.file.StandardOpenOption.CREATE_NEW);
                    }
                }
            }
            assertThat(remaining).isZero();
        }
    }
}
