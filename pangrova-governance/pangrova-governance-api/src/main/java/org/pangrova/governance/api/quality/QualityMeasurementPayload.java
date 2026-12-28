package org.pangrova.governance.api.quality;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.governance.api.lineage.SourceSnapshot;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/**
 * The immutable original of one measured rule in a manual RUN. A caller must obtain the
 * expected parent and definition from its authority, and verify object custody separately.
 * The definition retains the exact owner, tenant, table UUID and rule ID.
 */
@Internal
public final class QualityMeasurementPayload {
    public static final int MAX_BYTES = 1024 * 1024;
    private static final int MAX_TEXT = 4096;
    private static final int MAX_SOURCES = 1024;
    private static final String FORMAT = "manual-quality-run-v1";

    private record Body(String format, String executionId, DataQualityRule rule, String definitionSha256,
            Map<String, SourceSnapshot> sources, String sourceSha256, Instant checkTime, boolean passed,
            long totalRows, long failedRows, long executionTimeMs, String errorMessage) {}

    private final String executionId;
    private final QualityCheckResult result;
    private final String sourceSha256;
    private final String definitionSha256;
    private final byte[] bytes;
    private final String contentSha256;

    private QualityMeasurementPayload(Body body, QualityCheckResult result) {
        this.executionId = body.executionId();
        this.result = result;
        this.sourceSha256 = body.sourceSha256();
        this.definitionSha256 = body.definitionSha256();
        this.bytes = CanonicalJsonMapper.writeValueAsStringUnchecked(body).getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_BYTES) throw new IllegalArgumentException("Oversized quality measurement");
        this.contentSha256 = Sha256Digests.sha256Hex(bytes);
    }

    public String executionId() { return executionId; }
    public QualityCheckResult result() { return result; }
    public String sourceSha256() { return sourceSha256; }
    public String definitionSha256() { return definitionSha256; }
    public String contentSha256() { return contentSha256; }
    public byte[] bytes() { return bytes.clone(); }

    /** Check the admitted subject before opening any data read, and again at publication. */
    public static void requireSelection(String executionId, QualityExecutionIdentity subject,
            DataQualityRule selected) {
        if (selected == null || !selected.enabled() || subject == null || !subject.equals(selected.executionIdentity())
                || selected.tableId() == null || selected.tableId().equals(new UUID(0, 0))
                || selected.createdAt() == null || selected.updatedAt() == null
                || selected.updatedAt().isBefore(selected.createdAt())) {
            throw new IllegalArgumentException("Missing or changed manual quality selection");
        }
        QualityReadRequest.requireTarget(selected.catalogName(), selected.schemaName(), selected.tableName(),
                selected.tableId());
        text(executionId, MAX_TEXT);
        text(subject.principal(), 512);
        text(subject.tenantId(), 256);
        text(selected.ruleName(), 512);
        text(selected.catalogName(), 256);
        text(selected.schemaName(), 256);
        text(selected.tableName(), 256);
        text(selected.checkExpression(), MAX_TEXT);
        if (selected.message() != null) text(selected.message(), 1024);
        if (selected.schedule() != null) text(selected.schedule(), 128);
    }

    /** Encode a complete manual SQL measurement with the admitted definition and measured source versions. */
    public static QualityMeasurementPayload capture(String executionId, QualityExecutionIdentity subject,
            DataQualityRule selected, QualityCheckResult result) {
        requireSelection(executionId, subject, selected);
        if (result == null || result.resultId() != 0 || result.checkTime() == null || result.executionTimeMs() < 0
                || result.failedRows() < 0 || result.failedRows() > result.totalRows()
                || result.passed() != (result.failedRows() == 0) || result.passed() && result.errorMessage() != null) {
            throw new IllegalArgumentException("Invalid manual quality result");
        }
        var measurement = result.measurement();
        if (measurement == null || measurement.includesAppend() || !selected.equals(measurement.rule())) {
            throw new IllegalArgumentException("Missing or changed manual quality measurement");
        }
        if (result.errorMessage() != null) text(result.errorMessage(), MAX_BYTES);
        var sources = versions(selected, measurement.sources());
        var hash = Sha256Digests.sha256Hex(CanonicalJsonMapper.writeValueAsStringUnchecked(sources));
        var body = new Body(FORMAT, executionId, selected, measurement.definitionSha256(), sources, hash,
                result.checkTime(), result.passed(), result.totalRows(), result.failedRows(),
                result.executionTimeMs(), result.errorMessage());
        return new QualityMeasurementPayload(body, result);
    }

    /** Recompute both commitments and require an exact UTF-8 round trip, including field and source order. */
    public static QualityMeasurementPayload verify(byte[] bytes, String executionId, QualityExecutionIdentity subject,
            DataQualityRule selected) {
        if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("Invalid quality measurement length");
        }
        requireSelection(executionId, subject, selected);
        var original = bytes.clone();
        var body = CanonicalJsonMapper.readExactValueUnchecked(
                new String(original, StandardCharsets.UTF_8), Body.class);
        if (!FORMAT.equals(body.format()) || !executionId.equals(body.executionId()) || !selected.equals(body.rule())
                || body.sources() == null || body.sources().containsValue(null)) {
            throw new IllegalArgumentException("Quality measurement does not match the selected rule");
        }
        var result = new QualityCheckResult(0, selected.ruleId(), selected.ruleName(), selected.tableName(),
                selected.severity(), body.checkTime(), body.passed(), body.totalRows(), body.failedRows(),
                body.executionTimeMs(), body.errorMessage(), selected.tableId(),
                new QualityCheckResult.Measurement(selected, body.sources(), false));
        var verified = capture(executionId, subject, selected, result);
        if (!Arrays.equals(original, verified.bytes)) {
            throw new IllegalArgumentException("Noncanonical quality measurement");
        }
        return verified;
    }

    private static Map<String, SourceSnapshot> versions(DataQualityRule selected, Map<String, SourceSnapshot> sources) {
        if (sources.isEmpty() || sources.size() > MAX_SOURCES) {
            throw new IllegalArgumentException("Invalid quality source count");
        }
        String target = String.join(".", component(selected.catalogName()), component(selected.schemaName()),
                component(selected.tableName()));
        if (!sources.containsKey(target)) throw new IllegalArgumentException("Missing measured quality target");
        var ordered = new TreeMap<byte[], String>(Arrays::compareUnsigned);
        long units = 0;
        for (var entry : sources.entrySet()) {
            var snapshot = entry.getValue();
            units += text(entry.getKey(), MAX_TEXT) + text(snapshot.connectorId(), MAX_TEXT)
                    + text(snapshot.identity(), MAX_TEXT);
            if (units > MAX_BYTES) throw new IllegalArgumentException("Oversized quality source vector");
            ordered.put(entry.getKey().getBytes(StandardCharsets.UTF_8), entry.getKey());
        }
        var vector = new java.util.LinkedHashMap<String, SourceSnapshot>();
        ordered.values().forEach(key -> vector.put(key, sources.get(key)));
        return vector;
    }

    private static String component(String name) {
        String value = name.toLowerCase(Locale.ROOT);
        return value.contains(".") || value.contains("\"") ? "\"" + value.replace("\"", "\"\"") + "\"" : value;
    }

    private static int text(String value, int limit) {
        if (value == null || value.length() > limit || value.isBlank() || value.indexOf(0) >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw new IllegalArgumentException("Invalid quality measurement text");
        }
        return value.length();
    }
}
