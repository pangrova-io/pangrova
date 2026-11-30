package org.pangrova.coordinator.query.statement.dml;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.parser.api.ast.InsertStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.types.value.ColumnValue;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageImportRowsTest {
    @Test
    void joinedReceiptsProduceStableTypedFileRowsThroughActualParserAndEvaluator() {
        var first = new StageImportManifest.Source("a", "version-a", "etag-a", 4);
        var second = new StageImportManifest.Source("b", "version-b", "etag-b", 8);
        var manifest = manifest(first, second);
        var left = verified(first, "c".repeat(64));
        var right = verified(second, "d".repeat(64));
        var target = new StageImportRows.Target("lake", "data", "events", "file");
        var joined = Set.of(first.sha256(), second.sha256());
        var plan = StageImportRows.plan(manifest, List.of(right, left), joined, target);
        assertThat(StageImportRows.plan(manifest, List.of(left, right), joined, target)).isEqualTo(plan);
        assertThat(plan.childExecutionId()).isEqualTo(StageImportRows.childExecutionId(manifest.importId()));
        assertThat(plan.sqlSha256()).isEqualTo(Sha256Digests.sha256Hex(plan.sql()));
        var parsed = (InsertStatement) new AntlrSqlParser().parse(plan.sql());
        assertThat(parsed.columns()).contains(List.of("file"));
        assertThat(parsed.values()).hasSize(2);
        var row = (ColumnValue.RowValue) DmlExpressionEvaluator.extractLiteralColumnValue(
                parsed.values().get(0).get(0));
        assertThat(row.fields()).hasSize(5);
        assertThat(row.fields().get(0)).isEqualTo(left.governedFileUri());
        assertThat(row.fields().get(1)).isEqualTo("image/png");
        assertThat(row.fields().get(2)).isEqualTo(4L);
        assertThat(row.fields().get(3)).isEqualTo(left.receipt().object().checksum());
        assertThat(row.fields().get(4)).isNotNull();
        assertThatThrownBy(() -> StageImportRows.plan(manifest, List.of(left, right), Set.of(first.sha256()), target))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> StageImportRows.plan(manifest, List.of(left, left), joined, target))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static StageImportManifest manifest(StageImportManifest.Source first, StageImportManifest.Source second) {
        return new StageImportManifest(UUID.randomUUID(), "tenant", "alice", "stage-anchor", UUID.randomUUID(),
                Instant.EPOCH, "profile", UUID.randomUUID(), 1, "table-id", "b".repeat(64),
                Instant.parse("2026-11-30T01:02:03.123456Z"), List.of(second, first));
    }

    private static StageImportManifest.VerifiedCopy verified(StageImportManifest.Source source, String digest) {
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), digest, source.sizeBytes());
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(), object, "b".repeat(64), "image/png");
        return new StageImportManifest.VerifiedCopy(receipt,
                "pangrova-blob://v2/" + object.tenantScope() + "/" + "a".repeat(64) + "/" + digest);
    }
}
