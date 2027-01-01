package org.pangrova.testing.integration.e2e.speculation;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.ipc.ScanOptions;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.StructVector;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.testing.integration.control.file.FrozenStagePublicationAssertions;

import java.math.BigInteger;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Meta-native Stage/Lance observations for the original frozen Stage and managed Blob fixture. */
final class FrozenStageMetaOracle {
    private FrozenStageMetaOracle() {}

    static String genesisCohort(IndependentLocalProcesses processes, String catalog, URI endpoint, Path report)
            throws Exception {
        var authority = processes.stageAuthority();
        var head = authority.meta().lanceHead(authority.coordinator(), catalog, "default", "records");
        var declaration = processes.sourceDeclaration(catalog);
        var properties = declaration.properties();
        assertThat(head.version()).isZero();
        assertThat(head.rows()).isZero();
        assertThat(properties.get("native.storage.s3.endpoint")).isEqualTo(endpoint.toString());
        assertThat(properties.get("native.storage.s3.region")).isEqualTo("us-east-1");
        assertThat(properties.get("native.storage.s3.path-style-access")).isEqualTo("true");
        assertThat(properties.get("native.storage.s3.tls-enabled")).isEqualTo("true");
        var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3,
                head.uri(), endpoint.toString(), "us-east-1", Map.of(), Map.of("path-style-access", "true"));
        var hex = HexFormat.of();
        var hash = Sha256Digests.sha256();
        hash.update("pangrova.lance.managed-blob.stable-source.v1\0".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        for (String field : List.of(catalog, declaration.deployment().incarnation())) {
            Sha256Digests.updateUtf8Frame(hash, field);
        }
        hash.update(ByteBuffer.allocate(Long.BYTES).putLong(declaration.deployment().revision()).array());
        for (String field : List.of(ProcessSecurityAuthority.TENANT, head.table().toString())) {
            Sha256Digests.updateUtf8Frame(hash, field);
        }
        hash.update(ByteBuffer.allocate(Long.BYTES).putLong(head.generation()).array());
        Sha256Digests.updateUtf8Frame(hash, head.uri());
        hash.update(hex.parseHex(head.schemaSha256()));
        hash.update(hex.parseHex(location.revisionScopeSha256()));
        String cohort = "LANCE:S3:BLOB_EXTENT_ABI49_V1:" + hex.formatHex(hash.digest());
        JsonMapperFactory.shared().writeValue(report.toFile(), Map.ofEntries(
                Map.entry("testOnly", true), Map.entry("visibleVersion", 0),
                Map.entry("catalog", catalog),
                Map.entry("catalogIncarnation", declaration.deployment().incarnation()),
                Map.entry("catalogRevision", declaration.deployment().revision()),
                Map.entry("tableId", head.table().toString()), Map.entry("generation", head.generation()),
                Map.entry("tenant", ProcessSecurityAuthority.TENANT), Map.entry("uri", head.uri()),
                Map.entry("physicalSchemaSha256", head.schemaSha256()),
                Map.entry("exactProviderScope", location.revisionScopeSha256()), Map.entry("scope", cohort),
                Map.entry("note", "Actual allocated original head only; test-only release, not production evidence")));
        return cohort;
    }

    static ProcessMetaAuthority.OriginalLance cut(IndependentLocalProcesses processes, String catalog, long version)
            throws Exception {
        return cut(processes, catalog, "records", version);
    }

    static ProcessMetaAuthority.OriginalLance cut(IndependentLocalProcesses processes, String catalog, String table,
            long version) throws Exception {
        var authority = processes.stageAuthority();
        var cut = authority.meta().lance(authority.coordinator(), catalog, "default", table);
        assertThat(cut.reference().version()).isEqualTo(version);
        return cut;
    }

    static ProcessMetaAuthority.OriginalLance current(IndependentLocalProcesses processes, String catalog,
            String table) throws Exception {
        var authority = processes.stageAuthority();
        return authority.meta().lance(authority.coordinator(), catalog, "default", table);
    }

    static void requireDirectGenesis(IndependentLocalProcesses processes, ProcessMetaAuthority.OriginalLance cut,
            long expectedRows) throws Exception {
        assertThat(cut.reference().version()).isOne();
        assertThat(cut.rows()).isEqualTo(expectedRows);
        assertThat(cut.members()).isNotEmpty();
        requireExactObjects(processes, null, cut);
        var authority = processes.stageAuthority();
        var blob = authority.meta().retainedBlob(authority.coordinator(), IndependentFrozenStageNativePublication.CATALOG,
                "default", "records", 1);
        assertThat(blob.acceptance().rows()).isPositive();
        assertThat(blob.pack().revision().sizeBytes()).isPositive();
        assertThat(blob.parentFingerprint()).isEmpty();
    }

    static void requireExactObjects(IndependentLocalProcesses processes, IndependentStageStorage storage,
            ProcessMetaAuthority.OriginalLance cut) throws Exception {
        var receipts = new ArrayList<ExactReceipt>(cut.members());
        receipts.add(cut.manifest());
        assertThat(receipts).isNotEmpty();
        long total = 0;
        assertThat(receipts.stream().map(ExactReceipt::uri).distinct().count()).isEqualTo(receipts.size());
        for (var receipt : receipts) {
            var revision = receipt.revision();
            assertThat(revision.sizeBytes()).isPositive();
            assertThat(receipt.uri()).endsWith("/" + revision.objectKey());
            assertThat(receipt.sha256()).matches("[0-9a-f]{64}");
            total = Math.addExact(total, revision.sizeBytes());
        }
        assertThat(total).isPositive();
    }

    static void requireRowCount(IndependentLocalProcesses processes, ProcessMetaAuthority.OriginalLance current,
            ProcessMetaAuthority.OriginalLance previous, long rows, boolean extent) throws Exception {
        assertThat(current.reference().version()).isEqualTo(previous.reference().version() + 1);
        assertThat(current.rows()).isEqualTo(rows);
        assertThat(current.reference().membershipId()).isNotEqualTo(previous.reference().membershipId());
        assertThat(current.members()).containsAll(previous.members());
        var authority = processes.stageAuthority();
        var blob = authority.meta().retainedBlob(authority.coordinator(), IndependentFrozenStageNativePublication.CATALOG,
                "default", "records", current.reference().version());
        assertThat(blob.acceptance().version()).isEqualTo(current.reference().version());
        assertThat(blob.pack().revision().sizeBytes()).isPositive();
        if (extent) {
            assertThat(blob.parentFingerprint()).isEqualTo(previous.reference().membershipId());
            assertThat(blob.parentPack()).isNotEmpty();
        }
    }

    static void requireIndependentObservation(IndependentLocalProcesses processes,
            ProcessMetaAuthority.OriginalLance cut) throws Exception {
        var authority = processes.stageAuthority();
        var blob = authority.meta().retainedBlob(authority.coordinator(), IndependentFrozenStageNativePublication.CATALOG,
                "default", "records", cut.reference().version());
        assertThat(blob.pack().uri()).startsWith(cut.reference().datasetUri() + "/");
        assertThat(blob.pack().sha256()).matches("[0-9a-f]{64}");
        assertThat(blob.acceptance().manifest().uri())
                .isEqualTo(cut.reference().datasetUri() + "/" + cut.reference().manifestRelativePath());
    }

    static ExactManagedFileReference verifyStageFile(IndependentLocalProcesses processes,
            ProcessMetaAuthority.OriginalLance cut, IndependentStageStorage storage, Path root,
            FrozenStagePublicationAssertions.Published publication) throws Exception {
        assertThat(cut.reference().version()).isEqualTo(publication.version());
        assertThat(cut.reference().membershipId()).isEqualTo(publication.fingerprint());
        copyCut(cut, storage, root);
        assertThat(publication.sources()).hasSize(1);
        var source = publication.sources().get(0);
        try (var allocator = new RootAllocator(32L << 20);
                var dataset = Dataset.open(allocator, root.toString(),
                        new ReadOptions.Builder().setVersion(Math.toIntExact(publication.version())).build());
                var scan = dataset.newScan(new ScanOptions.Builder().columns(List.of("attachment")).batchSize(1).build());
                var batches = scan.scanBatches()) {
            assertThat(dataset.version()).isEqualTo(publication.version());
            int rows = 0;
            ExactManagedFileReference selected = null;
            while (batches.loadNextBatch()) {
                var batch = batches.getVectorSchemaRoot();
                if (batch.getRowCount() == 0) continue;
                assertThat(batch.getRowCount()).isEqualTo(1);
                assertThat(++rows).as("one FILE row in the accepted snapshot").isEqualTo(1);
                var file = (StructVector) batch.getVector("attachment");
                assertThat(file.isNull(0)).isFalse();
                var reference = ExactManagedFileReference.parse(
                        file.getChild("uri", VarCharVector.class).getObject(0).toString(),
                        file.getChild("mime_type", VarCharVector.class).getObject(0).toString(),
                        file.getChild("size", BigIntVector.class).get(0),
                        file.getChild("checksum", VarCharVector.class).getObject(0).toString());
                assertThat(Sha256Digests.sha256Hex(reference.uri())).isEqualTo(source.locatorSha256());
                assertThat(reference.mimeType()).isEqualTo("application/octet-stream");
                assertThat(reference.object().size()).isEqualTo(source.bytes());
                assertThat(reference.object().checksum()).isEqualTo(source.contentSha256());
                selected = reference;
            }
            assertThat(rows).isOne();
            return java.util.Objects.requireNonNull(selected);
        }
    }

    static void verifyBlobSnapshot(IndependentLocalProcesses processes, IndependentStageStorage storage,
            String catalog, long version, byte[] expected, Path root) throws Exception {
        var cut = cut(processes, catalog, version);
        copyCut(cut, storage, root);
        var python = System.getProperty("pangrova.e2e.lance.python", "python3");
        var report = root.resolveSibling(root.getFileName() + "-sdk.log");
        var process = new ProcessBuilder(python, "-I", "-c", """
                import hashlib, lance, sys
                assert lance.__version__ == "15.0.0"
                ds = lance.dataset(sys.argv[1])
                version = int(sys.argv[2])
                assert ds.version == version
                ids = ds.to_table(columns=['id'])['id'].to_pylist()
                assert ids == [101, 202, 303][:version], ids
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
                    finally:
                        blob.close()
                """, root.toString(), Long.toString(version), Integer.toString(expected.length),
                Sha256Digests.sha256Hex(expected))
                .redirectErrorStream(true).redirectOutput(report.toFile()).start();
        try {
            assertThat(process.waitFor(90, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(process.exitValue()).withFailMessage(() -> {
                try {
                    return Files.readString(report);
                } catch (java.io.IOException failure) {
                    return failure.getMessage();
                }
            }).isZero();
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    private static void copyCut(ProcessMetaAuthority.OriginalLance cut, IndependentStageStorage storage, Path root)
            throws Exception {
        Files.createDirectory(root);
        var base = cut.reference();
        var receipts = new ArrayList<ExactReceipt>(cut.members());
        receipts.add(cut.manifest());
        for (var receipt : receipts) {
            var revision = receipt.revision();
            var uri = URI.create(receipt.uri());
            String bucket = uri.getHost();
            String key = uri.getPath().substring(1);
            assertThat(revision.objectKey()).isEqualTo(key);
            var stored = storage.objects().getObjectAsBytes(r -> r.bucket(bucket).key(key)
                    .versionId(revision.versionId()));
            assertThat(stored.response().versionId()).isEqualTo(revision.versionId());
            byte[] bytes = stored.asByteArray();
            assertThat(bytes).hasSize(Math.toIntExact(revision.sizeBytes()));
            assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(receipt.sha256());
            String relative = receipt.uri().equals(cut.manifest().uri())
                    ? sdkManifestPath(base.version())
                    : receipt.uri().substring(base.datasetUri().length() + 1);
            var file = root.resolve(relative);
            Files.createDirectories(file.getParent());
            Files.write(file, bytes);
        }
    }

    static String sdkManifestPath(long version) {
        var reverse = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE).subtract(BigInteger.valueOf(version));
        return String.format(Locale.ROOT, "_versions/%020d.manifest", reverse);
    }

    static LanceWriteBinding requireHeldFileCopy(IndependentLocalProcesses processes,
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
                && permission.columns().equals(Set.of("attachment")));
        assertThat(entry.receipt().state()).isEqualTo(org.pangrova.persistence.query.api.enums.WriteCommitState.COMMITTED);
        var progress = processes.originalWriteProgress(execution);
        assertThat(progress.phase()).isEqualTo(org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.SOURCE_COMMITTED);
        assertThat(progress.retired()).contains(true);
        return write;
    }

    static boolean retainedFileCommitted(IndependentLocalProcesses processes, String execution, String source) {
        try {
            var progress = processes.originalWriteProgress(execution);
            return progress.phase() == org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.SOURCE_COMMITTED
                    && progress.retired().orElse(false);
        } catch (java.io.IOException unavailable) {
            return false;
        }
    }
}
