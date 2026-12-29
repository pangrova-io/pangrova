package org.pangrova.metastore.client;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.iceberg.LiveQualityTable;
import org.pangrova.filesystem.s3.object.VersionedTestBucket;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityMeasurementPayload;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.QualityWrite;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** Check the private original as the isolated store owner, never through the public HTTP projection. */
final class LiveWriteEvidence {
    private LiveWriteEvidence() {}

    static void verify(Path directory, VersionedTestBucket frames, LiveQualityTable table, QualityWrite write)
            throws Exception {
        boolean published = write == QualityWrite.WARNING;
        var original = table.verifyWrite(published);
        String execution = Files.readString(directory.resolve("insert-query"));
        String[] binding = Files.readString(directory.resolve("quality-owner-binding")).split("/");
        long id = Long.parseLong(binding[1]);
        assertEquals(original.uuid(), binding[0]);
        var versions = frames.versions().stream().filter(it -> it.objectKey().contains("/governance/quality/")).toList();
        assertEquals(1, versions.size());
        var version = versions.get(0);
        byte[] bytes = frames.readExact(version, Duration.ofSeconds(5));
        var body = CanonicalJsonMapper.readTree(new String(bytes, StandardCharsets.UTF_8));
        assertEquals("write-quality-v2", body.required("format").textValue());
        assertEquals(execution, body.required("execution").textValue());
        assertEquals(id, body.required("ruleRevision").longValue());
        String event = QualityResultAuthorityClient.eventSha256("tenant-a", execution, id, List.of(id));
        assertEquals(frames.location().baseKey() + "/governance/quality/" + event + "/"
                + Sha256Digests.sha256Hex(bytes) + ".bin", version.objectKey());
        if (published) {
            assertEquals(Files.readString(directory.resolve("exact-fingerprint")),
                    body.required("commitFingerprint").textValue());
            assertFalse(body.hasNonNull("rejectedWorkerReceipt"));
        } else {
            var receipt = org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt.decode(
                    body.required("rejectedWorkerReceipt").binaryValue());
            assertEquals(execution, receipt.seal().getAttempt().getQueryOrJobId());
            String attempt = java.util.HexFormat.of().formatHex(
                    receipt.seal().getCanonicalRequestChecksum().getDigest().toByteArray());
            assertEquals(original.location() + "/data/attempt-" + attempt + ".parquet", receipt.object().uri());
        }
        assertEquals(1, body.required("measurements").size());
        var measured = body.required("measurements").required(0);
        assertEquals("false", measured.required("includesAppend").toString());
        assertEquals(5, measured.required("counts").required("totalRows").longValue());
        assertEquals(2, measured.required("counts").required("failedRows").longValue());
        byte[] committed = measured.required("committed").binaryValue();
        var initial = CanonicalJsonMapper.readTree(new String(committed, StandardCharsets.UTF_8));
        var row = initial.required("measurements").required(0);
        var rule = CanonicalJsonMapper.readValue(row.required("rule").toString(), DataQualityRule.class);
        var owner = new QualityExecutionIdentity("lake-owner", "tenant-a");
        assertEquals(owner, rule.executionIdentity());
        assertEquals("positive", rule.ruleName());
        assertEquals("id > 0", rule.checkExpression());
        assertEquals(original.uuid(), rule.tableId().toString());
        assertEquals(id, rule.ruleId());
        assertEquals(write.name(), rule.severity().name());
        var evidence = QualityMeasurementPayload.verify(committed, execution, owner, id, List.of(rule));
        assertEquals(evidence.sourceSha256(), body.required("sourceSha256").textValue());
        assertEquals(1, initial.required("sources").size());
        assertEquals(Long.toString(original.currentSnapshot().snapshotId()),
                initial.required("sources").required("lake.sales.orders").required("identity").textValue());
        var result = evidence.results().get(0);
        assertFalse(result.passed());
        assertEquals(5, result.totalRows());
        assertEquals(2, result.failedRows());
        assertEquals(result.measurement().definitionSha256(), row.required("definitionSha256").textValue());
    }
}
