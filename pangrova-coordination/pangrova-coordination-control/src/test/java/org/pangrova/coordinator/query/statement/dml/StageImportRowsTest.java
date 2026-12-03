package org.pangrova.coordinator.query.statement.dml;

import org.pangrova.common.enums.StagePublicationMode;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;
import org.pangrova.parser.api.ast.InsertStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.types.value.ColumnValue;

import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageImportRowsTest {
    @Test
    void joinedReceiptsProduceStableTypedFileRowsThroughActualParserAndEvaluator() {
        var first = new StageImportManifest.Source("a", "version-a", "etag-a", 4);
        var second = new StageImportManifest.Source("b", "version-b", "etag-b", 8);
        var manifest = manifest(StagePublicationMode.GOVERNED_CONTENT, first, second);
        var left = verified(first, "c".repeat(64));
        var right = verified(second, "d".repeat(64));
        var target = new StageImportRows.Target("lake", "data", "events", "file");
        var joined = Set.of(first.sha256(), second.sha256());
        var plan = StageImportRows.plan(manifest, List.of(right, left), joined, target);
        assertThat(StageImportRows.plan(manifest, List.of(left, right), joined, target)).isEqualTo(plan);
        assertThat(plan.childExecutionId()).isEqualTo(StageImportRows.childExecutionId(manifest.importId()));
        assertThat(plan.sqlSha256()).isEqualTo(Sha256Digests.sha256Hex(plan.sql()));
        assertThat(plan.rowManifestSha256()).isEqualTo("9f51283f4d63b757af01e323b57984ced2754778c6322cfae19b595bb9a62f3f");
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

    @Test
    void exactSelectedFileRowsUseOneCanonicalSqlProjectionAndKeepProviderIdentityOpaque() {
        var first = new StageImportManifest.Source("a", "version-a", "etag-a", 4);
        var second = new StageImportManifest.Source("b", "version-b", "etag-b", 8);
        var manifest = manifest(StagePublicationMode.EXACT_VERSIONED, first, second);
        var left = selected(first, "c".repeat(64));
        var right = selected(second, "d".repeat(64));
        var target = new StageImportRows.Target("lake", "data", "events", "file");
        assertThatThrownBy(() -> StageImportRows.plan(manifest, List.of(), Set.of(), target))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("publication mode");
        UUID generation = UUID.randomUUID();
        try (var keys = ManagedFileCapabilityKeyring.resolve(generation, Map.of(generation, "fixture"),
                ref -> Base64.getEncoder().encodeToString(new byte[32]))) {
            var plan = StageImportRows.exactPlan(manifest, List.of(right, left), keys, target);
            assertThat(StageImportRows.exactPlan(manifest, List.of(left, right), keys, target)).isEqualTo(plan);
            assertThat(plan.expectedRows()).isEqualTo(2);
            assertThat(plan.sqlSha256()).isEqualTo(Sha256Digests.sha256Hex(plan.sql()));
            var parsed = (InsertStatement) new AntlrSqlParser().parse(plan.sql());
            assertThat(parsed.columns()).contains(List.of("file"));
            assertThat(parsed.values()).hasSize(2);
            for (int i = 0; i < plan.rows().size(); i++) {
                var value = plan.rows().get(i);
                var row = (ColumnValue.RowValue) DmlExpressionEvaluator.extractLiteralColumnValue(
                        parsed.values().get(i).get(0));
                assertThat(row.fields()).hasSize(5);
                assertThat(row.fields().get(0)).isEqualTo(value.uri());
                assertThat(row.fields().get(1)).isEqualTo(value.mimeType());
                assertThat(row.fields().get(2)).isEqualTo(value.sizeBytes());
                assertThat(row.fields().get(3)).isEqualTo(value.checksum());
                assertThat(row.fields().get(4)).isNotNull();
                var reference = ExactManagedFileReference.parse(value.uri(), value.mimeType(), value.sizeBytes(),
                        value.checksum());
                keys.requireExactReference(reference, i == 0 ? left.revision() : right.revision());
            }
            assertThat(StageImportRows.requestFingerprint(manifest, plan)).isEqualTo(
                    StageImportRows.requestFingerprint(manifest,
                            StageImportRows.exactPlan(manifest, List.of(right, left), keys, target)));
            assertThatThrownBy(() -> StageImportRows.exactPlan(manifest, List.of(left), keys, target))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static StageImportManifest.JoinedExactCopy selected(StageImportManifest.Source source, String digest) {
        var receipt = verified(source, digest).receipt();
        var revision = new ExactObjectRevision(StorageType.OSS, "f".repeat(64), "isolated/selected",
                "original-revision", source.sizeBytes());
        return new StageImportManifest.JoinedExactCopy(receipt,
                new ManagedFileRevision(UUID.randomUUID(), receipt.object(), receipt.mimeType(), revision));
    }

    private static StageImportManifest manifest(StagePublicationMode publicationMode,
            StageImportManifest.Source first, StageImportManifest.Source second) {
        return new StageImportManifest(UUID.randomUUID(), "tenant", "alice", "stage-anchor", UUID.randomUUID(),
                Instant.EPOCH, "profile", UUID.randomUUID(), 1, "table-id", "b".repeat(64), publicationMode,
                Instant.parse("2026-11-30T01:02:03.123456Z"), List.of(second, first));
    }

    private static StageImportManifest.VerifiedCopy verified(StageImportManifest.Source source, String digest) {
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), digest, source.sizeBytes());
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(), object, "b".repeat(64), "image/png");
        return new StageImportManifest.VerifiedCopy(receipt,
                "pangrova-blob://v2/" + object.tenantScope() + "/" + "a".repeat(64) + "/" + digest);
    }
}
