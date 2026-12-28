package org.pangrova.governance.api.quality;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.governance.api.lineage.SourceSnapshot;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/**
 * The immutable original of all measured rules in a manual RUN. A caller must obtain the
 * expected parent and definition from its authority, and verify object custody separately.
 * The definition retains the exact owner, tenant, table UUID and rule ID.
 */
@Internal
public final class QualityMeasurementPayload {
    public static final int MAX_BYTES = 1024 * 1024;
    public static final int MAX_RULES = 64;
    private static final int MAX_TEXT = 4096;
    private static final int MAX_SOURCES = 1024;
    private static final String FORMAT = "manual-quality-run-v2";

    private record Body(String format, String executionId, long ruleRevision, Map<String, SourceSnapshot> sources,
            String sourceSha256, List<Item> measurements) {}

    private record Item(DataQualityRule rule, String definitionSha256, String sourceSha256, Instant checkTime,
            boolean passed, long totalRows, long failedRows, long executionTimeMs, String errorMessage) {}

    private final String executionId;
    private final long ruleRevision;
    private final List<QualityCheckResult> results;
    private final String sourceSha256;
    private final byte[] bytes;
    private final String contentSha256;

    private QualityMeasurementPayload(Body body, List<QualityCheckResult> results) {
        this.executionId = body.executionId();
        this.ruleRevision = body.ruleRevision();
        this.results = List.copyOf(results);
        this.sourceSha256 = body.sourceSha256();
        this.bytes = CanonicalJsonMapper.writeValueAsStringUnchecked(body).getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_BYTES) throw new IllegalArgumentException("Oversized quality measurement");
        this.contentSha256 = Sha256Digests.sha256Hex(bytes);
    }

    public String executionId() { return executionId; }
    public long ruleRevision() { return ruleRevision; }
    public List<Long> ruleIds() { return results.stream().map(QualityCheckResult::ruleId).toList(); }
    public List<QualityCheckResult> results() { return results; }
    public String sourceSha256() { return sourceSha256; }
    public String contentSha256() { return contentSha256; }
    public byte[] bytes() { return bytes.clone(); }

    /** Validate the whole selection before any child runs. Rule IDs are immutable CREATE revisions. */
    public static void requireSelection(String executionId, QualityExecutionIdentity subject,
            long ruleRevision, List<DataQualityRule> selected) {
        if (selected == null || selected.isEmpty() || selected.size() > MAX_RULES) {
            throw new IllegalArgumentException("Manual quality RUN requires between 1 and 64 rules");
        }
        text(executionId, MAX_TEXT);
        long previous = 0;
        var names = new HashSet<String>();
        var first = selected.get(0);
        for (var rule : selected) {
            requireRule(subject, rule);
            if (rule.ruleId() <= previous || rule.ruleId() > ruleRevision || !names.add(rule.ruleName())
                    || !first.tableId().equals(rule.tableId()) || !first.catalogName().equals(rule.catalogName())
                    || !first.schemaName().equals(rule.schemaName()) || !first.tableName().equals(rule.tableName())) {
                throw new IllegalArgumentException("Manual quality rules require one ordered table selection");
            }
            previous = rule.ruleId();
        }
    }

    private static void requireRule(QualityExecutionIdentity subject, DataQualityRule selected) {
        if (selected == null || !selected.enabled() || subject == null || !subject.equals(selected.executionIdentity())
                || selected.tableId() == null || selected.tableId().equals(new UUID(0, 0))
                || selected.createdAt() == null || selected.updatedAt() == null
                || selected.updatedAt().isBefore(selected.createdAt())) {
            throw new IllegalArgumentException("Missing or changed manual quality selection");
        }
        QualityReadRequest.requireTarget(selected.catalogName(), selected.schemaName(), selected.tableName(),
                selected.tableId());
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

    /** One original contains every result, with one exact source vector shared by all rules. */
    public static QualityMeasurementPayload capture(String executionId, QualityExecutionIdentity subject,
            long ruleRevision, List<DataQualityRule> selected, List<QualityCheckResult> results) {
        requireSelection(executionId, subject, ruleRevision, selected);
        if (results == null || results.size() != selected.size()) {
            throw new IllegalArgumentException("Incomplete manual quality batch");
        }
        results = List.copyOf(results);
        var items = new ArrayList<Item>(results.size());
        var sources = versions(selected.get(0), checked(selected.get(0), results.get(0)).sources());
        var hash = Sha256Digests.sha256Hex(CanonicalJsonMapper.writeValueAsStringUnchecked(sources));
        int textBudget = MAX_BYTES;
        for (int i = 0; i < results.size(); i++) {
            var result = results.get(i);
            var measurement = checked(selected.get(i), result);
            if (!measurement.sources().equals(sources) || result.totalRows() != results.get(0).totalRows()) {
                throw new IllegalArgumentException("Quality measurements do not share the same counted source");
            }
            if (result.errorMessage() != null) textBudget -= text(result.errorMessage(), textBudget);
            items.add(new Item(measurement.rule(), measurement.definitionSha256(), hash, result.checkTime(),
                    result.passed(), result.totalRows(), result.failedRows(), result.executionTimeMs(),
                    result.errorMessage()));
        }
        var body = new Body(FORMAT, executionId, ruleRevision, sources, hash, items);
        return new QualityMeasurementPayload(body, results);
    }

    private static QualityCheckResult.Measurement checked(DataQualityRule selected, QualityCheckResult result) {
        if (result == null || result.resultId() != 0 || result.checkTime() == null || result.executionTimeMs() < 0
                || result.failedRows() < 0 || result.failedRows() > result.totalRows()
                || result.passed() != (result.failedRows() == 0) || result.passed() && result.errorMessage() != null) {
            throw new IllegalArgumentException("Invalid manual quality result");
        }
        var measurement = result.measurement();
        if (measurement == null || measurement.includesAppend() || !selected.equals(measurement.rule())) {
            throw new IllegalArgumentException("Missing or changed manual quality measurement");
        }
        return measurement;
    }

    /** Recompute all commitments and require an exact UTF-8 round trip, including field and source order. */
    public static QualityMeasurementPayload verify(byte[] bytes, String executionId, QualityExecutionIdentity subject,
            long ruleRevision, List<DataQualityRule> selected) {
        if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("Invalid quality measurement length");
        }
        requireSelection(executionId, subject, ruleRevision, selected);
        var original = bytes.clone();
        var body = CanonicalJsonMapper.readExactValueUnchecked(
                new String(original, StandardCharsets.UTF_8), Body.class);
        if (body == null || !FORMAT.equals(body.format()) || !executionId.equals(body.executionId())
                || ruleRevision != body.ruleRevision() || body.measurements() == null
                || body.measurements().size() != selected.size() || body.sources() == null
                || body.sources().containsValue(null)) {
            throw new IllegalArgumentException("Quality measurement does not match the selected rules");
        }
        var verified = capture(executionId, subject, ruleRevision, selected, restore(body, selected));
        if (!Arrays.equals(original, verified.bytes)) {
            throw new IllegalArgumentException("Noncanonical quality measurement");
        }
        return verified;
    }

    private static List<QualityCheckResult> restore(Body body, List<DataQualityRule> selected) {
        var sources = Map.copyOf(body.sources());
        var results = new ArrayList<QualityCheckResult>(selected.size());
        for (int i = 0; i < selected.size(); i++) {
            var item = body.measurements().get(i);
            var rule = selected.get(i);
            if (item == null || !rule.equals(item.rule())) throw new IllegalArgumentException("Quality rule changed");
            results.add(new QualityCheckResult(0, rule.ruleId(), rule.ruleName(), rule.tableName(), rule.severity(),
                    item.checkTime(), item.passed(), item.totalRows(), item.failedRows(), item.executionTimeMs(),
                    item.errorMessage(), rule.tableId(), new QualityCheckResult.Measurement(rule, sources, false)));
        }
        return results;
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
