package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.testing.integration.control.ai.SubmittedModelDeployment;
import org.pangrova.testing.integration.e2e.ai.GeneratedSqlPublicationAssertions.PublicationReceipt;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Original INSERT, immutable published source manifest and the complete original pair from each fenced Native attempt. */
record IndependentGeneratedAppend(PublicationReceipt receipt, String stagingUri, int formatMajor,
        List<ArtifactObject> objects, String artifact, String generation, String source, String target,
        java.util.Map<String,String> modelSignatures) {
    org.pangrova.testing.integration.e2e.ai.GeneratedSqlPublicationAssertions.NativeReceipt nativeReceipt(String logicalModel) {
        var signature = java.util.Objects.requireNonNull(modelSignatures.get(logicalModel), "Model not in original dispatch");
        return new org.pangrova.testing.integration.e2e.ai.GeneratedSqlPublicationAssertions.NativeReceipt(artifact,
                generation, source, receipt.snapshot(), receipt.manifestDigest(), target, signature);
    }

    static IndependentGeneratedAppend observe(IndependentLocalProcesses p, String query, String catalog, String schema,
            String table, String column, int rows) throws Exception {
        var a = p.stageAuthority();
        return a.meta().generatedAppend(a.coordinator(), query, catalog, schema, table, column, rows);
    }

    static IndependentGeneratedAppend read(DataInputStream in, IndependentStageStorage storage, String scope,
            String query, String target, int expectedRows) throws Exception {
        String selected = in.readUTF(), proposal = in.readUTF(), fingerprint = in.readUTF(), declaration = in.readUTF();
        UUID table = UUID.fromString(in.readUTF());
        long head = in.readLong(), snapshot = in.readLong();
        String metadata = in.readUTF(), build = in.readUTF(), content = in.readUTF(), provider = in.readUTF(),
                observedScope = in.readUTF(), key = in.readUTF(), version = in.readUTF();
        long size = in.readLong();
        String job = in.readUTF(), canonical = in.readUTF(), manifest = in.readUTF(), reports = in.readUTF(),
                generation = in.readUTF(), artifact = in.readUTF();
        int modelCount = in.readInt();
        if (modelCount <= 0 || modelCount > 256) throw new IOException("Invalid original model roster");
        var models = new java.util.HashMap<String,String>();
        for (int i=0; i<modelCount; i++) {
            var original = SubmittedModelDeployment.read(in);
            var independentlyAuthorized = SubmittedModelDeployment.read(in);
            var signature = original.requireCurrent(independentlyAuthorized);
            if (models.putIfAbsent(original.name(), signature) != null) {
                throw new IOException("Invalid original dispatch model");
            }
        }
        String staging = in.readUTF(), source = in.readUTF();
        int major = in.readInt(), pages = in.readInt();
        if (pages <= 0 || pages > 4096) throw new IOException("Invalid Native receipt count");
        var completions = new ArrayList<ProcessMetaAuthority.NativeCompletion>();
        var names = new ArrayList<String>();
        for (int i = 0; i < pages; i++) {
            names.add(in.readUTF());
            completions.add(new ProcessMetaAuthority.NativeCompletion(in.readInt(), in.readInt(), bytes(in, 4096),
                    bytes(in, 48 * 1024)));
        }
        assertThat(selected).isEqualTo(query);
        assertThat(fingerprint).matches("[0-9a-f]{64}");
        assertThat(staging).isNotBlank();
        assertThat(snapshot).isPositive();
        assertThat(provider).isEqualTo("S3");
        assertThat(observedScope).isEqualTo(scope);
        assertThat(version).isNotBlank().isNotEqualTo("null");
        assertThat(key).isEqualTo("private/source-frame/generated/" + proposal + "/" + build + "/" + content + ".manifest");
        assertThat(size).isBetween(1L, 1024L * 1024);
        byte[] body;
        try (var original = storage.objects().getObject(request -> request.bucket(storage.sourceBucket())
                .expectedBucketOwner("123456789012").key(key).versionId(version))) {
            assertThat(original.response().versionId()).isEqualTo(version);
            assertThat(original.response().contentLength()).isEqualTo(size);
            body = original.readNBytes(Math.toIntExact(size) + 1);
        }
        assertThat(body).hasSize(Math.toIntExact(size));
        assertThat(Sha256Digests.sha256Hex(body)).isEqualTo(content);
        var dig = Sha256Digests.sha256();
        dig.update("PANGROVA-GENERATED-NATIVE-BUILD-V17\0".getBytes(StandardCharsets.US_ASCII));
        assertThat(HexFormat.of().formatHex(dig.digest(body))).isEqualTo(build);
        try (var original = new DataInputStream(new ByteArrayInputStream(body))) {
            byte[] prefix = "PANGROVA-GENERATED-APPEND-MANIFEST-V17\0".getBytes(StandardCharsets.US_ASCII);
            assertThat(original.readNBytes(prefix.length)).containsExactly(prefix);
            assertThat(text(original)).isEqualTo(query);
            assertThat(hash(original)).isEqualTo(proposal);
            assertThat(new UUID(original.readLong(), original.readLong())).isEqualTo(table);
            assertThat(original.readLong()).isEqualTo(head);
            assertThat(original.readLong()).isEqualTo(snapshot);
            assertThat(hash(original)).isEqualTo(metadata);
            assertThat(hash(original)).isEqualTo(declaration);
            int count = original.readUnsignedShort();
            assertThat(count).isBetween(1, 256);
            var distinct = new HashSet<String>();
            for (int n = 0; n < count; n++) {
                var column = text(original);
                assertThat(distinct.add(column)).isTrue();
                String actualJob = text(original), originalHash = hash(original), manifestHash = hash(original),
                        reportsHash = hash(original);
                if (column.equals(target)) {
                    assertThat(actualJob).isEqualTo(job);
                    assertThat(originalHash).isEqualTo(canonical);
                    assertThat(manifestHash).isEqualTo(manifest);
                    assertThat(reportsHash).isEqualTo(reports);
                }
            }
            assertThat(distinct).contains(target);
            assertThat(original.read()).isEqualTo(-1);
        }
        assertThat(pages).isEqualTo(expectedRows);
        var workers = new HashSet<String>();
        var outputs = new ArrayList<ArtifactObject>();
        var originals = new HashSet<String>();
        var reportsDigest = Sha256Digests.sha256();
        reportsDigest.update("PANGROVA-GENERATION-NATIVE-REPORTS-V1\0".getBytes(StandardCharsets.US_ASCII));
        long total = 0;
        String execution = new GenerationJobKey(ProcessSecurityAuthority.TENANT, job).executionId();
        for (int rank = 0; rank < pages; rank++) {
            var receipt = completions.get(rank);
            reportsDigest.update(Sha256Digests.sha256().digest(receipt.report()));
            var report = IndependentMaterializedDatasetE2ETest.nativeReport(receipt, job);
            assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
            var attempt = report.getAttempt();
            assertThat(attempt.getQueryOrJobId()).isEqualTo(execution);
            assertThat(attempt.getExecutionOwner().getOwnerId()).isNotBlank();
            assertThat(attempt.getExecutionOwner().getOwnerIncarnation()).isNotBlank();
            assertThat(attempt.getExecutionOwner().getFencingToken()).isPositive();
            var worker = attempt.getWorkerExecutionIdentity().getIncarnationId();
            assertThat(worker).isNotBlank();
            workers.add(worker);
            var result = report.getArtifactWork();
            assertThat(result.getPageId()).isEqualTo(names.get(rank));
            assertThat(result.hasError()).isFalse();
            assertThat(result.getStagingGeneration()).isEqualTo(generation);
            assertThat(result.getSourceId()).isEqualTo(source);
            assertThat(result.getSourceSnapshot()).isEqualTo(Long.toString(snapshot));
            assertThat(result.getOutputsList()).extracting(ArtifactObject::getObjectRole)
                    .containsExactlyInAnyOrder("GENERATED_VALUES", "ROW_LOCATORS");
            var original = result.getOutputs(0).getSourceObjectId();
            assertThat(original).isNotBlank();
            assertThat(originals.add(original)).isTrue();
            for (var object : result.getOutputsList()) {
                assertThat(object.getSourceObjectId()).isEqualTo(original);
                assertThat(object.getSizeBytes()).isPositive();
                assertThat(object.getRowCount()).isOne();
                assertThat(object.getChecksum().getAlgorithm()).isEqualTo(Checksum.Algorithm.ALGORITHM_SHA256);
                assertThat(object.getChecksum().getDigest().size()).isEqualTo(32);
                total = Math.addExact(total, object.getSizeBytes());
                outputs.add(object);
            }
        }
        assertThat(HexFormat.of().formatHex(reportsDigest.digest())).isEqualTo(reports);
        assertThat(outputs).hasSize(2 * expectedRows);
        return new IndependentGeneratedAppend(new PublicationReceipt(Long.toString(snapshot), fingerprint, total,
                manifest, java.util.Set.copyOf(workers)), staging, major, List.copyOf(outputs), artifact, generation, source,
                target, java.util.Map.copyOf(models));
    }

    private static String text(DataInputStream in) throws IOException {
        int length = in.readUnsignedShort();
        if (length == 0 || length > 1024) throw new IOException("Invalid original field length");
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static String hash(DataInputStream in) throws IOException {
        byte[] bytes = new byte[32];
        in.readFully(bytes);
        return HexFormat.of().formatHex(bytes);
    }

    private static byte[] bytes(DataInputStream in, int bound) throws IOException {
        int n = in.readInt();
        if (n <= 0 || n > bound) throw new IOException("Invalid Native receipt length");
        var value = new byte[n];
        in.readFully(value);
        return value;
    }
}
