package org.pangrova.governance.api.quality;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.governance.api.quality.QualityCheckResult.Measurement;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QualityMeasurementPayloadTest {
    private static final String ID = "run-17";
    private static final String TABLE = "lake.sales.orders";
    private static final Instant AT = Instant.parse("2026-12-26T00:00:00.123456Z");
    private static final QualityExecutionIdentity OWNER = new QualityExecutionIdentity("analyst", "tenant-a");
    private static final UUID UUID_A = UUID.fromString("dec00000-0000-4000-8000-000000000074");
    private static final DataQualityRule RULE = rule(41, UUID_A, "id > 0");
    private static final SourceSnapshot VERSION = new SourceSnapshot("iceberg", "23");

    @Test
    void exactBytesCommitToDefinitionAndUnsignedUtf8SourceOrder() {
        var versions = new LinkedHashMap<String, SourceSnapshot>();
        versions.put("𐀀.sales.orders", VERSION);
        versions.put("\ue000.sales.orders", VERSION);
        versions.put(TABLE, VERSION);
        var result = result(new Measurement(RULE, versions, false), true, 2, 0, null);
        var encoded = capture(result);
        byte[] bytes = encoded.bytes();
        var read = verify(bytes);
        assertThat(read.results().get(0)).isEqualTo(result);
        assertThat(read.results().get(0).measurement().definitionSha256()).isEqualTo(result.measurement().definitionSha256());
        assertThat(read.contentSha256()).isEqualTo(Sha256Digests.sha256Hex(bytes));
        String text = new String(bytes, StandardCharsets.UTF_8);
        assertThat(text).containsSubsequence(TABLE, "\ue000.sales.orders", "𐀀.sales.orders");
        assertThat(read.sourceSha256()).isEqualTo(Sha256Digests.sha256Hex(
                text.substring(text.indexOf("{\"" + TABLE), text.indexOf(",\"sourceSha256\""))));
        versions.remove(TABLE);
        bytes[0] = 0;
        assertThat(read.bytes()).containsExactly(encoded.bytes());
        assertThat(encoded.results().get(0).measurement().sources()).containsEntry(TABLE, VERSION);
    }

    @Test
    void changedAuthorityOrSourceCannotClaimTheOriginalMeasurement() {
        var encoded = capture(result(new Measurement(RULE, Map.of(TABLE, VERSION), false), false, 10, 2, "超限"));
        var bytes = encoded.bytes();
        assertThat(verify(bytes).results().get(0)).isEqualTo(encoded.results().get(0));
        for (var value : List.of(rule(42, UUID_A, "id > 0"), rule(41, UUID.randomUUID(), "id > 0"),
                rule(41, UUID_A, "id > 1"))) {
            assertThatThrownBy(() -> QualityMeasurementPayload.verify(bytes, ID, OWNER, 50, List.of(value)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        for (var other : List.of(new QualityExecutionIdentity("reader", "tenant-a"),
                new QualityExecutionIdentity("analyst", "tenant-b"))) {
            assertThatThrownBy(() -> QualityMeasurementPayload.verify(bytes, ID, other, 50, List.of(RULE)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> QualityMeasurementPayload.verify(bytes, "run-18", OWNER, 50, List.of(RULE)))
                .isInstanceOf(IllegalArgumentException.class);
        String original = new String(bytes, StandardCharsets.UTF_8);
        for (String changed : List.of(original + " ", original + "{}", original.replace("\"23\"", "\"24\""),
                original.replace("\"passed\":false", "\"passed\":false,\"passed\":false"),
                original.replace(encoded.sourceSha256(), "a".repeat(64)),
                original.replace(encoded.results().get(0).measurement().definitionSha256(), "b".repeat(64)),
                original.replace("manual-quality-run-v2", "scheduled-quality-run-v1"),
                original.replace("\"failedRows\":2", "\"failedRows\":0"),
                original.replace("\"failedRows\":2", "\"failedRows\":\"2\""))) {
            assertThat(changed).isNotEqualTo(original);
            assertThatThrownBy(() -> verify(changed.getBytes(StandardCharsets.UTF_8)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void missingOrInconsistentEvidenceIsRejected() {
        var evidence = new Measurement(RULE, Map.of(TABLE, VERSION), false);
        for (var invalid : List.of(result(null, true, 1, 0, null),
                result(evidence.withAppend(), true, 1, 0, null),
                result(new Measurement(RULE, Map.of(), false), true, 1, 0, null),
                result(new Measurement(RULE, Map.of("lake.private.other", VERSION), false), true, 1, 0, null),
                result(new Measurement(RULE, Map.of(TABLE, new SourceSnapshot(null, "23")), false), true, 1, 0, null),
                result(evidence, false, 0, 0, null), result(evidence, true, -1, 0, null),
                result(evidence, true, 1, 1, null), result(evidence, false, 1, 2, null),
                result(evidence, false, 1, -1, null), result(evidence, true, 1, 0, "failed"),
                result(evidence, false, 1, 1, "\ud800"))) {
            assertThatThrownBy(() -> capture(invalid)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void storageCeilingAppliesToEncodedBytesIncludingEscaping() {
        var evidence = new Measurement(RULE, Map.of(TABLE, VERSION), false);
        var initial = capture(result(evidence, false, 1, 1, "x"));
        int count = QualityMeasurementPayload.MAX_BYTES - initial.bytes().length + 1;
        var full = capture(result(evidence, false, 1, 1, "x".repeat(count)));
        assertThat(full.bytes()).hasSize(QualityMeasurementPayload.MAX_BYTES);
        assertThat(verify(full.bytes()).contentSha256()).isEqualTo(full.contentSha256());
        assertThatThrownBy(() -> capture(result(evidence, false, 1, 1, "x".repeat(count - 1) + "\"")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> verify(new byte[QualityMeasurementPayload.MAX_BYTES + 1]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void completeBatchCommitsToTheRuleSetOrderAndOneSourceVector() {
        var second = another(42);
        var rules = List.of(RULE, second);
        var first = result(new Measurement(RULE, Map.of(TABLE, VERSION), false), true, 2, 0, null);
        var results = List.of(first, failed(second, VERSION, 2));
        var batch = QualityMeasurementPayload.capture(ID, OWNER, 50, rules, results);
        assertThat(batch.ruleIds()).containsExactly(41L, 42L);
        assertThat(QualityMeasurementPayload.verify(batch.bytes(), ID, OWNER, 50, rules).results())
                .containsExactlyElementsOf(results);
        assertThatThrownBy(() -> verify(batch.bytes())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> QualityMeasurementPayload.verify(batch.bytes(), ID, OWNER, 51, rules))
                .isInstanceOf(IllegalArgumentException.class);
        for (var changed : List.of(List.of(first), List.of(first, first), List.of(first, failed(second, VERSION, 3)),
                List.of(first, failed(second, new SourceSnapshot("iceberg", "24"), 2)))) {
            assertThatThrownBy(() -> QualityMeasurementPayload.capture(ID, OWNER, 50, rules, changed))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void rejectIncompleteOrForeignSelectionsBeforeReading() {
        for (var invalid : List.of(List.<DataQualityRule>of(), List.of(RULE, RULE), List.of(another(43), RULE),
                List.of(RULE, rule(42, UUID_A, "id > 3")), List.of(RULE, another(51)),
                List.of(RULE, rule(42, UUID.randomUUID(), "id > 3")))) {
            assertThatThrownBy(() -> QualityMeasurementPayload.requireSelection(ID, OWNER, 50, invalid))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var rules = java.util.stream.LongStream.rangeClosed(1, 65).mapToObj(QualityMeasurementPayloadTest::another)
                .toList();
        QualityMeasurementPayload.requireSelection(ID, OWNER, 65, rules.subList(0, 64));
        assertThatThrownBy(() -> QualityMeasurementPayload.requireSelection(ID, OWNER, 65, rules))
                .hasMessageContaining("64");
    }

    private static DataQualityRule another(long id) {
        return new DataQualityRule(id, "min" + id, "lake", "sales", "orders", "id > 1", Severity.WARNING,
                null, true, null, AT, AT, OWNER, UUID_A);
    }

    private static QualityCheckResult failed(DataQualityRule rule, SourceSnapshot version, long rows) {
        return new QualityCheckResult(0, rule.ruleId(), rule.ruleName(), rule.tableName(), rule.severity(),
                AT.plusSeconds(1), false, rows, 1, 5, "failed", rule.tableId(),
                new Measurement(rule, Map.of(TABLE, version), false));
    }

    private static QualityMeasurementPayload capture(QualityCheckResult result) {
        return QualityMeasurementPayload.capture(ID, OWNER, 50, List.of(RULE), List.of(result));
    }

    private static QualityMeasurementPayload verify(byte[] bytes) {
        return QualityMeasurementPayload.verify(bytes, ID, OWNER, 50, List.of(RULE));
    }

    private static QualityCheckResult result(Measurement measured, boolean passed, long total, long failed, String error) {
        return new QualityCheckResult(0, RULE.ruleId(), RULE.ruleName(), RULE.tableName(), RULE.severity(),
                AT.plusSeconds(1), passed, total, failed, 5, error, RULE.tableId(), measured);
    }

    private static DataQualityRule rule(long id, UUID table, String check) {
        return new DataQualityRule(id, "positive", "lake", "sales", "orders", check, Severity.WARNING,
                null, true, null, AT, AT, OWNER, table);
    }
}
